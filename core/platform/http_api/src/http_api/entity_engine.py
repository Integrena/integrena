"""Industry-agnostic Layer-1 metadata-driven EntityCatalogProviderPort service."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from types import MappingProxyType

from connections import ConnectionRepositoryPort
from http_api._entity_detail import fetch_entity_record_detail
from http_api._entity_engine_helpers import (
    PII_LIST_RESOURCE_ID,
    PiiAccessMode,
    build_list_audit_metadata,
    preflight_pii_audit,
    record_pii_view_audit,
    resolve_connection_entity_target,
    to_entity_descriptor,
    validate_entity_specs,
    validate_extra_filters,
)
from http_api.audit_helpers import utc_now
from http_api.entity_ports import (
    ConnectionEntityRecordsFilterDto,
    EntityCatalogEntrySummaryDto,
    EntityCatalogProviderPort,
    EntityDescriptorDto,
    EntityRecordDetailResultDto,
    EntityRecordsFilterDto,
    EntityRecordsPageResultDto,
    OrphanQualityReportResultDto,
)
from http_api.observability.ports import RecordLineageServicePort
from http_api.pii_masking import serialize_entity_row
from http_api.ports import AuthenticatedOperator, PlatformOpsStorePort
from http_api.sqlalchemy_entity_store import GenericEntityStorePort
from runtime.entity_specs import EntityTableSpec, OrphanCheckRule, PiiVisibilityMode
from runtime.read_model_contracts import CustomEntityReaderPort
from seedwork import DomainError, JsonDict, Result, ValidationError

_EMPTY_READERS: Mapping[str, CustomEntityReaderPort] = MappingProxyType({})


class PlatformEntityCatalogService(EntityCatalogProviderPort):
    """Generic Layer-1 entity explorer, PII masking, audit gate, and orphan-check engine."""

    def __init__(
        self,
        *,
        specs: Sequence[EntityTableSpec],
        orphan_rules: Sequence[OrphanCheckRule] = (),
        entity_store: GenericEntityStorePort | None = None,
        audit_store: PlatformOpsStorePort | None = None,
        connection_repo: ConnectionRepositoryPort | None = None,
        custom_readers: Mapping[str, CustomEntityReaderPort] = _EMPTY_READERS,
        lineage_service: RecordLineageServicePort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._specs: tuple[EntityTableSpec, ...] = tuple(specs)
        self._by_key, self._by_canonical = validate_entity_specs(self._specs)
        self._orphan_rules: tuple[OrphanCheckRule, ...] = tuple(orphan_rules)
        self._entity_store = entity_store
        self._audit_store = audit_store
        self._connections = connection_repo
        self._custom_readers = dict(custom_readers)
        self._lineage_service = lineage_service
        self._clock = clock

    def _resolve_spec(self, entity_key: str) -> EntityTableSpec | None:
        return self._by_key.get(entity_key.strip().lower())

    def resolve_entity_descriptor(self, entity_key: str) -> EntityDescriptorDto | None:
        spec = self._resolve_spec(entity_key)
        return to_entity_descriptor(spec) if spec is not None else None

    async def resolve_connection_entity_descriptor(
        self, *, connection_id: str, entity_id: str
    ) -> Result[EntityDescriptorDto, DomainError]:
        res = await resolve_connection_entity_target(
            connections=self._connections,
            by_canonical=self._by_canonical,
            connection_id=connection_id,
            entity_id=entity_id,
        )
        if res.is_err:
            return Result.fail(res.unwrap_err())
        _, spec = res.unwrap()
        return Result.ok(to_entity_descriptor(spec))

    async def list_entities(self) -> Result[tuple[EntityCatalogEntrySummaryDto, ...], DomainError]:
        visible_specs = tuple(spec for spec in self._specs if spec.explorer_visible)
        counts: Mapping[str, int] = (
            await self._entity_store.count_entities(visible_specs)
            if self._entity_store is not None
            else {}
        )
        return Result.ok(
            tuple(
                EntityCatalogEntrySummaryDto(
                    spec=to_entity_descriptor(spec),
                    total_count=int(counts.get(spec.entity_key, 0)),
                )
                for spec in visible_specs
            )
        )

    async def _fetch_rows_for_spec(
        self,
        *,
        spec: EntityTableSpec,
        query: EntityRecordsFilterDto,
        safe_limit: int,
        safe_offset: int,
    ) -> Result[tuple[int, tuple[JsonDict, ...]], DomainError]:
        custom_reader = self._custom_readers.get(spec.entity_key)
        if custom_reader is not None:
            page_res = await custom_reader.list_rows(
                query=query.query,
                connection_id=query.connection_id,
                status=query.status,
                extra_filters=query.extra_filters,
                limit=safe_limit,
                offset=safe_offset,
                visibility_mode=query.visibility_mode,
            )
            if page_res.is_err:
                return Result.fail(page_res.unwrap_err())
            custom_page = page_res.unwrap()
            return Result.ok((custom_page.total_count, custom_page.items))
        if self._entity_store is None:
            return Result.ok((0, ()))
        raw_page = await self._entity_store.list_rows(
            spec,
            query=query.query,
            connection_id=query.connection_id,
            status=query.status,
            extra_filters=query.extra_filters,
            limit=safe_limit,
            offset=safe_offset,
        )
        rows = tuple(
            serialize_entity_row(raw_row, spec, visibility_mode=query.visibility_mode)
            for raw_row in raw_page.items
        )
        return Result.ok((raw_page.total_count, rows))

    async def list_entity_records(
        self, query: EntityRecordsFilterDto, *, operator: AuthenticatedOperator | None
    ) -> Result[EntityRecordsPageResultDto, DomainError]:
        spec = self._resolve_spec(query.entity_key)
        if spec is None:
            return Result.fail(
                ValidationError(
                    code="UNSUPPORTED_ENTITY",
                    message=f"Unknown canonical entity key '{query.entity_key}'.",
                    remediation_hint="Use /api/v1/data/entities to discover valid entity keys.",
                )
            )
        filter_err = validate_extra_filters(spec, query.extra_filters)
        if filter_err is not None:
            return Result.fail(filter_err)
        audit_now_res = preflight_pii_audit(
            spec=spec,
            visibility_mode=query.visibility_mode,
            operator=operator,
            audit_store=self._audit_store,
            clock=self._clock,
            access_mode=PiiAccessMode.LIST,
        )
        if audit_now_res.is_err:
            return Result.fail(audit_now_res.unwrap_err())
        audit_now = audit_now_res.unwrap()

        safe_limit, safe_offset = max(1, min(query.limit, 200)), max(0, query.offset)
        pii_masked = spec.pii_protected and query.visibility_mode is not PiiVisibilityMode.UNMASKED
        fetch_res = await self._fetch_rows_for_spec(
            spec=spec, query=query, safe_limit=safe_limit, safe_offset=safe_offset
        )
        if fetch_res.is_err:
            return Result.fail(fetch_res.unwrap_err())
        total_count, rows = fetch_res.unwrap()

        if audit_now is not None and operator is not None:
            audit_err = await record_pii_view_audit(
                audit_store=self._audit_store,
                operator=operator,
                spec=spec,
                access_mode=PiiAccessMode.LIST,
                resource_id=PII_LIST_RESOURCE_ID,
                reason=f"Operator viewed unmasked {spec.entity_key} list page ({len(rows)} rows).",
                metadata=build_list_audit_metadata(
                    entity_key=spec.entity_key,
                    safe_limit=safe_limit,
                    safe_offset=safe_offset,
                    row_count=len(rows),
                    connection_id=query.connection_id,
                ),
                now=audit_now,
            )
            if audit_err is not None:
                return Result.fail(audit_err)

        return Result.ok(
            EntityRecordsPageResultDto(
                spec=to_entity_descriptor(spec),
                total_count=total_count,
                limit=safe_limit,
                offset=safe_offset,
                pii_masked=pii_masked,
                rows=rows,
            )
        )

    async def list_connection_entity_records(
        self, query: ConnectionEntityRecordsFilterDto, *, operator: AuthenticatedOperator | None
    ) -> Result[EntityRecordsPageResultDto, DomainError]:
        target_res = await resolve_connection_entity_target(
            connections=self._connections,
            by_canonical=self._by_canonical,
            connection_id=query.connection_id,
            entity_id=query.entity_id,
        )
        if target_res.is_err:
            return Result.fail(target_res.unwrap_err())
        conn_id, spec = target_res.unwrap()
        return await self.list_entity_records(
            EntityRecordsFilterDto(
                entity_key=spec.entity_key,
                query=query.query,
                connection_id=conn_id,
                status=query.status,
                extra_filters=query.extra_filters,
                limit=query.limit,
                offset=query.offset,
                visibility_mode=query.visibility_mode,
            ),
            operator=operator,
        )

    async def get_entity_record_detail(
        self,
        *,
        entity_key: str,
        record_id: str,
        visibility_mode: PiiVisibilityMode,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordDetailResultDto, DomainError]:
        return await fetch_entity_record_detail(
            spec=self._resolve_spec(entity_key),
            entity_key=entity_key,
            record_id=record_id,
            expected_connection_id=None,
            visibility_mode=visibility_mode,
            operator=operator,
            entity_store=self._entity_store,
            audit_store=self._audit_store,
            lineage_service=self._lineage_service,
            clock=self._clock,
        )

    async def get_connection_entity_record_detail(
        self,
        *,
        connection_id: str,
        entity_id: str,
        record_id: str,
        visibility_mode: PiiVisibilityMode,
        operator: AuthenticatedOperator | None,
    ) -> Result[EntityRecordDetailResultDto, DomainError]:
        target_res = await resolve_connection_entity_target(
            connections=self._connections,
            by_canonical=self._by_canonical,
            connection_id=connection_id,
            entity_id=entity_id,
        )
        if target_res.is_err:
            return Result.fail(target_res.unwrap_err())
        conn_id, spec = target_res.unwrap()
        return await fetch_entity_record_detail(
            spec=spec,
            entity_key=spec.entity_key,
            record_id=record_id,
            expected_connection_id=conn_id,
            visibility_mode=visibility_mode,
            operator=operator,
            entity_store=self._entity_store,
            audit_store=self._audit_store,
            lineage_service=self._lineage_service,
            clock=self._clock,
        )

    async def get_orphan_quality_report(self) -> Result[OrphanQualityReportResultDto, DomainError]:
        checks = (
            await self._entity_store.run_orphan_checks(self._orphan_rules)
            if self._entity_store is not None
            else ()
        )
        return Result.ok(
            OrphanQualityReportResultDto(
                total_orphan_count=sum(c.orphan_count for c in checks),
                checks=checks,
            )
        )


__all__ = ["PlatformEntityCatalogService", "to_entity_descriptor"]
