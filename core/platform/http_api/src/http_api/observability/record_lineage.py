"""Industry-agnostic Layer-1 metadata-driven record detail lineage resolver."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from sqlalchemy import ColumnElement, MetaData, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAudit, SqlAlchemyRawEventAuditRepository
from database import Base, SessionProviderPort
from delivery_ledger import SqlAlchemyDeliveryLedgerRepository
from entity_map import SqlAlchemyGlobalEntityMapRepository
from http_api.observability._serializers import (
    build_default_filter_predicates,
    serialize_gem_entry,
    serialize_trace_item,
)
from http_api.pii_masking import apply_pii_mask
from runtime.entity_specs import (
    EntityRelationshipSpec,
    EntityTableSpec,
    PiiMaskStrategy,
    PiiVisibilityMode,
    RelationshipDirection,
)
from runtime.read_model_contracts import (
    DeliveryWorkflowIdResolverPort,
    RecordContextItemDto,
    empty_record_lineage_dict,
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
    serialize_record_context_item_dict,
)
from seedwork import JsonDict
from strace import (
    SqlAlchemyTraceRecordLinkRepository,
    SqlAlchemyTraceRepository,
    TraceLineageItemDTO,
)

_MAX_RELATED_PER_EDGE = 5
_MAX_DELIVERIES = 25
_MAX_TRACE_LINKS = 20


def _pii_mask_for_column(spec: EntityTableSpec, column_name: str) -> PiiMaskStrategy:
    for col in spec.columns:
        if col.key == column_name:
            return col.pii_mask if col.pii else PiiMaskStrategy.NONE
    for extra in spec.extra_serialized_fields:
        if extra.key == column_name:
            return extra.pii_mask
    return PiiMaskStrategy.NONE


def _is_pii_column(spec: EntityTableSpec, column_name: str) -> bool:
    for col in spec.columns:
        if col.key == column_name:
            return col.pii
    for extra in spec.extra_serialized_fields:
        if extra.key == column_name:
            return extra.pii_mask is not PiiMaskStrategy.NONE
    return False


async def _resolve_relationship_context_items(
    *,
    session: AsyncSession,
    metadata: MetaData,
    spec: EntityTableSpec,
    specs_by_key: Mapping[str, EntityTableSpec],
    raw_row: Mapping[str, object],
    pii_masked: bool,
) -> tuple[RecordContextItemDto, ...]:
    items: list[RecordContextItemDto] = []
    seen: set[tuple[str, str, str | None]] = set()

    for rel in spec.relationships:
        raw_val = raw_row.get(rel.source_column)
        if raw_val is None:
            continue
        str_val = str(raw_val).strip()
        if not str_val:
            continue
        if pii_masked and _is_pii_column(spec, rel.source_column):
            continue

        target_spec = specs_by_key.get(rel.target_entity_key)
        if target_spec is None or target_spec.table_name is None:
            continue
        if target_spec.table_name not in metadata.tables:
            continue

        matched_rows = await _fetch_related_rows(
            session=session,
            metadata=metadata,
            target_spec=target_spec,
            rel=rel,
            source_value=raw_val,
        )
        if matched_rows:
            for row in matched_rows:
                pk_val = row.get(target_spec.primary_key) or row.get(target_spec.id_column)
                if pk_val is None:
                    continue
                target_id = str(row.get(target_spec.primary_key) or row.get(target_spec.id_column))
                display_raw: object = pk_val
                if pii_masked:
                    pk_mask = _pii_mask_for_column(target_spec, target_spec.primary_key)
                    if pk_mask is not PiiMaskStrategy.NONE:
                        display_raw = apply_pii_mask(pk_val, pk_mask)
                display_val = str(display_raw) if display_raw is not None else "***"
                dedup_key = (rel.target_entity_key, target_id, rel.label)
                if dedup_key in seen:
                    continue
                seen.add(dedup_key)
                items.append(
                    RecordContextItemDto(
                        key=rel.source_column,
                        label=rel.label,
                        value=display_val,
                        target_entity_key=target_spec.entity_key,
                        target_record_id=target_id,
                    )
                )
        elif rel.direction is RelationshipDirection.PARENT:
            dedup_key = (rel.target_entity_key, str_val, rel.label)
            if dedup_key not in seen:
                seen.add(dedup_key)
                items.append(
                    RecordContextItemDto(
                        key=rel.source_column,
                        label=rel.label,
                        value=str_val,
                        target_entity_key=target_spec.entity_key,
                        target_record_id=str_val,
                    )
                )
    return tuple(items)


async def _fetch_related_rows(
    *,
    session: AsyncSession,
    metadata: MetaData,
    target_spec: EntityTableSpec,
    rel: EntityRelationshipSpec,
    source_value: object,
) -> Sequence[Mapping[str, object]]:
    if target_spec.table_name is None:
        return ()
    table = metadata.tables[target_spec.table_name]
    if rel.target_column not in table.c:
        return ()
    predicates: list[ColumnElement[bool]] = [
        table.c[rel.target_column] == source_value,
        *build_default_filter_predicates(metadata, target_spec),
    ]
    stmt = select(table).where(*predicates).limit(_MAX_RELATED_PER_EDGE)
    return [dict(r) for r in (await session.execute(stmt)).mappings().all()]


class PlatformRecordLineageService:
    """Generic Root-1 record lineage resolver powered by EntityTableSpec & platform ledgers."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort,
        specs: Sequence[EntityTableSpec],
        delivery_workflow_id_resolver: DeliveryWorkflowIdResolverPort | None = None,
        metadata: MetaData | None = None,
    ) -> None:
        self._db_provider = db_provider
        self._specs_by_key: dict[str, EntityTableSpec] = {
            spec.entity_key.strip().lower(): spec for spec in specs
        }
        self._delivery_workflow_id_resolver = delivery_workflow_id_resolver
        self._metadata = metadata if metadata is not None else Base.metadata

    async def resolve_record_lineage(
        self,
        *,
        entity_key: str,
        record_id: str,
        raw_row: Mapping[str, object],
        pii_masked: bool,
        non_pii_lineage_payload: bool,
        pii_protected: bool,
    ) -> JsonDict:
        """Resolve related entities, GEM links, inbound raw event, traces, and deliveries."""
        spec = self._specs_by_key.get(entity_key.strip().lower())
        if spec is None:
            return empty_record_lineage_dict()

        clean_record_id = record_id.strip()
        raw_pk = raw_row.get(spec.primary_key)
        primary_val = str(raw_pk).strip() if raw_pk is not None and str(raw_pk).strip() else ""

        lineage_payload_visibility = (
            PiiVisibilityMode.UNMASKED
            if (not pii_masked and (pii_protected or non_pii_lineage_payload))
            else PiiVisibilityMode.MASKED
        )

        async with self._db_provider.read_only_snapshot_session() as session:
            context_items = await _resolve_relationship_context_items(
                session=session,
                metadata=self._metadata,
                spec=spec,
                specs_by_key=self._specs_by_key,
                raw_row=raw_row,
                pii_masked=pii_masked,
            )

            gem_repo = SqlAlchemyGlobalEntityMapRepository(session)
            gem_entries = list(
                await gem_repo.list_for_canonical_row(
                    entity_type=spec.canonical_entity_type,
                    canonical_row_id=clean_record_id,
                )
            )
            if not gem_entries and primary_val:
                gem_entries = list(
                    await gem_repo.find_by_natural_key(
                        entity_type=spec.canonical_entity_type,
                        natural_key=primary_val,
                    )
                )
            if gem_entries:
                group_entries = await gem_repo.list_by_group(
                    entity_type=spec.canonical_entity_type,
                    group_id=gem_entries[0].group_id,
                )
                if group_entries:
                    gem_entries = list(group_entries)

            link_repo = SqlAlchemyTraceRecordLinkRepository(session)
            record_links = await link_repo.list_by_record(
                spec.entity_key, clean_record_id, limit=_MAX_TRACE_LINKS
            )
            if not record_links and primary_val and primary_val != clean_record_id:
                record_links = await link_repo.list_by_record(
                    spec.entity_key, primary_val, limit=_MAX_TRACE_LINKS
                )

            trace_ids: list[str] = []
            for tid_candidate in (
                *(lnk.trace_id for lnk in record_links),
                *(g.last_trace_id for g in gem_entries if g.last_trace_id),
                raw_row.get("trace_id"),
            ):
                if isinstance(tid_candidate, str) and tid_candidate.strip():
                    clean_tid = tid_candidate.strip()
                    if clean_tid not in trace_ids:
                        trace_ids.append(clean_tid)

            trace_repo = SqlAlchemyTraceRepository(session)
            traces_by_id: dict[str, TraceLineageItemDTO] = {}
            for tid in trace_ids[:5]:
                for item in await trace_repo.get_trace_lineage(tid):
                    traces_by_id[item.trace_id] = item
            traces = tuple(traces_by_id.values())

            raw_repo = SqlAlchemyRawEventAuditRepository(session)
            raw_event: RawEventAudit | None = None
            for ev_id_field in ("raw_event_id", "source_event_id"):
                ev_val = raw_row.get(ev_id_field)
                if isinstance(ev_val, str) and ev_val.strip():
                    raw_event = await raw_repo.get_by_id(ev_val.strip())
                    if raw_event is not None:
                        break
            if raw_event is None:
                for tid in trace_ids[:3]:
                    raw_event = await raw_repo.get_by_trace_id(tid)
                    if raw_event is not None:
                        break
            corr_val = raw_row.get("correlation_id")
            if raw_event is None and isinstance(corr_val, str) and corr_val.strip():
                raw_event = await raw_repo.get_by_correlation_id(corr_val.strip())

            query_keys: list[str] = []
            for candidate in (
                clean_record_id,
                primary_val,
                corr_val if isinstance(corr_val, str) else None,
                raw_row.get("temporal_workflow_id"),
                *trace_ids[:5],
                raw_event.trace_id if raw_event is not None else None,
                raw_event.correlation_id if raw_event is not None else None,
            ):
                if isinstance(candidate, str) and candidate.strip():
                    clean_cand = candidate.strip()
                    if clean_cand not in query_keys:
                        query_keys.append(clean_cand)

            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            deliveries = (
                tuple(
                    await delivery_repo.find_matching_queries(
                        tuple(query_keys), limit=_MAX_DELIVERIES
                    )
                )
                if query_keys
                else ()
            )

            workflow_id: str | None = None
            wf_val = raw_row.get("temporal_workflow_id")
            if isinstance(wf_val, str) and wf_val.strip():
                workflow_id = wf_val.strip()
            if workflow_id is None and self._delivery_workflow_id_resolver is not None:
                first_corr_dlv = next(
                    (d for d in deliveries if d.correlation_id and d.correlation_id.strip()),
                    None,
                )
                if first_corr_dlv is not None:
                    workflow_id = self._delivery_workflow_id_resolver.derive_workflow_id(
                        first_corr_dlv
                    )

        return {
            "context_items": [serialize_record_context_item_dict(item) for item in context_items],
            "workflow_id": workflow_id,
            "raw_event": (
                serialize_raw_event_lineage_dict(
                    raw_event,
                    visibility_mode=lineage_payload_visibility,
                )
                if raw_event is not None
                else None
            ),
            "batches": [],
            "deliveries": [
                serialize_delivery_lineage_dict(
                    d,
                    visibility_mode=lineage_payload_visibility,
                )
                for d in deliveries
            ],
            "gem_entries": [serialize_gem_entry(g) for g in gem_entries],
            "traces": [serialize_trace_item(t) for t in traces],
        }


__all__ = ["PlatformRecordLineageService"]
