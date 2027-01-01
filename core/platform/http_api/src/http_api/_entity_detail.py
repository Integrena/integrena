"""Single-record detail retrieval, IDOR ownership verification, PII masking, and lineage helper."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from http_api._entity_engine_helpers import (
    PiiAccessMode,
    build_detail_audit_metadata,
    preflight_pii_audit,
    record_pii_view_audit,
    to_entity_descriptor,
)
from http_api.entity_ports import EntityRecordDetailResultDto
from http_api.observability.ports import RecordLineageServicePort
from http_api.pii_masking import serialize_entity_row
from http_api.ports import AuthenticatedOperator, PlatformOpsStorePort
from http_api.sqlalchemy_entity_store import GenericEntityStorePort
from runtime.entity_specs import EntityTableSpec, PiiVisibilityMode
from runtime.read_model_contracts import empty_record_lineage_dict
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError


async def fetch_entity_record_detail(
    *,
    spec: EntityTableSpec | None,
    entity_key: str,
    record_id: str,
    expected_connection_id: str | None,
    visibility_mode: PiiVisibilityMode,
    operator: AuthenticatedOperator | None,
    entity_store: GenericEntityStorePort | None,
    audit_store: PlatformOpsStorePort | None,
    lineage_service: RecordLineageServicePort | None,
    clock: Callable[[], datetime],
) -> Result[EntityRecordDetailResultDto, DomainError]:
    """Fetch, verify ownership, mask, audit, and resolve cross-entity lineage for one record."""
    if spec is None or not spec.supports_detail:
        return Result.fail(
            ValidationError(
                code="UNSUPPORTED_ENTITY",
                message=f"Record detail inspection is not supported for '{entity_key}'.",
                remediation_hint="Provide a PostgreSQL canonical entity key.",
            )
        )
    clean_id = record_id.strip()
    if not clean_id:
        return Result.fail(
            ValidationError(
                code="VALIDATION_ERROR",
                message="record_id must be non-empty.",
                remediation_hint="Provide a canonical record ID or business key.",
            )
        )
    audit_now_res = preflight_pii_audit(
        spec=spec,
        visibility_mode=visibility_mode,
        operator=operator,
        audit_store=audit_store,
        clock=clock,
        access_mode=PiiAccessMode.DETAIL,
    )
    if audit_now_res.is_err:
        return Result.fail(audit_now_res.unwrap_err())
    audit_now = audit_now_res.unwrap()

    raw_row = (
        await entity_store.get_row_by_id(spec, record_id=clean_id)
        if entity_store is not None
        else None
    )
    expected_conn = (
        expected_connection_id.strip()
        if expected_connection_id and expected_connection_id.strip()
        else None
    )
    row_conn_val = (
        raw_row.get(spec.connection_id_column)
        if raw_row is not None and spec.connection_id_column is not None
        else None
    )
    if raw_row is None or (expected_conn is not None and row_conn_val != expected_conn):
        return Result.fail(
            NotFoundError(
                code="RECORD_NOT_FOUND",
                message=f"{spec.label} record '{clean_id}' was not found.",
                remediation_hint="Verify the entity_key and record_id.",
            )
        )

    resolved_id = str(raw_row.get(spec.id_column) or clean_id)
    pii_masked = spec.pii_protected and visibility_mode is not PiiVisibilityMode.UNMASKED
    data = serialize_entity_row(raw_row, spec, visibility_mode=visibility_mode)

    if audit_now is not None and operator is not None:
        audit_err = await record_pii_view_audit(
            audit_store=audit_store,
            operator=operator,
            spec=spec,
            access_mode=PiiAccessMode.DETAIL,
            resource_id=resolved_id,
            reason=f"Operator viewed unmasked {spec.entity_key} record '{resolved_id}'.",
            metadata=build_detail_audit_metadata(
                entity_key=spec.entity_key, expected_connection_id=expected_conn
            ),
            now=audit_now,
        )
        if audit_err is not None:
            return Result.fail(audit_err)

    lineage: JsonDict = (
        await lineage_service.resolve_record_lineage(
            entity_key=spec.entity_key,
            record_id=resolved_id,
            raw_row=raw_row,
            pii_masked=pii_masked,
            non_pii_lineage_payload=spec.non_pii_lineage_payload,
            pii_protected=spec.pii_protected,
        )
        if lineage_service is not None
        else empty_record_lineage_dict()
    )
    desc = to_entity_descriptor(spec)
    return Result.ok(
        EntityRecordDetailResultDto(
            entity_key=desc.entity_key,
            record_id=resolved_id,
            pii_masked=pii_masked,
            columns=desc.columns,
            data=data,
            lineage=lineage,
        )
    )


__all__ = ["fetch_entity_record_detail"]
