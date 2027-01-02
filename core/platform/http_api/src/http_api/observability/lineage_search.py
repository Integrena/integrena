"""Industry-agnostic Layer-1 Global Support & 4-Stage Lineage Search Engine."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from enum import StrEnum

from sqlalchemy import ColumnElement, MetaData, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from audit import RawEventAudit, RawEventAuditRecord, RawEventStatus, raw_event_audit_to_domain
from database import Base, SessionProviderPort, escape_ilike
from delivery_ledger import (
    DeliveryLedgerEntry,
    DeliveryStatus,
    SqlAlchemyDeliveryLedgerRepository,
)
from entity_map import (
    GemSyncStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRecord,
    SqlAlchemyGlobalEntityMapRepository,
    gem_entry_to_domain,
)
from http_api.observability._serializers import (
    build_default_filter_predicates,
    serialize_gem_entry,
    serialize_trace_item,
)
from http_api.pii_masking import serialize_entity_row
from runtime.entity_specs import (
    EntityTableSpec,
    PiiMaskStrategy,
    PiiVisibilityMode,
)
from runtime.read_model_contracts import (
    serialize_delivery_lineage_dict,
    serialize_raw_event_lineage_dict,
)
from seedwork import DomainError, JsonDict, JsonValue, Result, ValidationError
from strace import (
    SqlAlchemyTraceRepository,
    TraceLineageItemDTO,
    TraceRecordLinkRecord,
)


class DiagnosisSeverity(StrEnum):
    """Typed severity levels for Root-1 Global Lineage Support Diagnosis cards."""

    ERROR = "ERROR"
    WARNING = "WARNING"
    INFO = "INFO"
    HEALTHY = "HEALTHY"


_FAILED_GEM_SYNC_STATUSES: frozenset[GemSyncStatus] = frozenset(
    {GemSyncStatus.FAILED, GemSyncStatus.CONFLICT}
)

_MAX_MATCHED_PER_ENTITY = 10
_MAX_TOTAL_MATCHED = 25
_MAX_RELATED_PER_EDGE = 5
_MAX_TOTAL_RELATED = 30
_MAX_RAW_EVENTS = 25
_MAX_DELIVERIES = 25
_MAX_GEM_ENTRIES = 25
_MAX_TRACES = 25


def searchable_columns_for_visibility(
    spec: EntityTableSpec,
    *,
    visibility_mode: PiiVisibilityMode,
) -> tuple[str, ...]:
    """Return searchable columns after excluding PII columns when visibility is MASKED.

    Prevents PII existence-oracle probing (e.g. ``?q=alice@example.com``) by operators
    who lack ``OPS_PII_READ``.
    """
    if visibility_mode is PiiVisibilityMode.UNMASKED:
        return spec.search_columns
    pii_cols: set[str] = {col.key for col in spec.columns if col.pii}
    pii_cols.update(
        extra.key
        for extra in spec.extra_serialized_fields
        if extra.pii_mask is not PiiMaskStrategy.NONE
    )
    return tuple(col for col in spec.search_columns if col not in pii_cols)


def _build_diagnosis(
    *,
    matched_count: int,
    raw_events: Sequence[RawEventAudit],
    deliveries: Sequence[DeliveryLedgerEntry],
    traces: Sequence[TraceLineageItemDTO],
    gem_entries: Sequence[GlobalEntityMapEntry],
) -> JsonDict:
    failed_dlvs = [d for d in deliveries if d.status is DeliveryStatus.FAILED]
    quarantined_raw = [
        e for e in raw_events if e.status in (RawEventStatus.QUARANTINED, RawEventStatus.FAILED)
    ]
    failed_gem = [g for g in gem_entries if g.sync_status in _FAILED_GEM_SYNC_STATUSES]

    if failed_dlvs:
        first_err = failed_dlvs[0]
        return {
            "severity": DiagnosisSeverity.ERROR.value,
            "has_failures": True,
            "headline": (
                f"{len(failed_dlvs)} outbound delivery failure(s) detected "
                f"(target: {first_err.target_system})."
            ),
            "remediation_hint": (
                first_err.error_detail
                or "Inspect the failed DeliveryLedger entry and trigger surgical replay."
            ),
        }
    if quarantined_raw:
        first_q = quarantined_raw[0]
        return {
            "severity": DiagnosisSeverity.WARNING.value,
            "has_failures": True,
            "headline": (
                f"{len(quarantined_raw)} inbound event(s) quarantined or failed "
                f"({first_q.quarantine_reason_code or first_q.status.value})."
            ),
            "remediation_hint": (
                first_q.remediation_hint
                or "Inspect quarantined inbound payload and replay after fixing source data."
            ),
        }
    if failed_gem:
        first_g = failed_gem[0]
        return {
            "severity": DiagnosisSeverity.WARNING.value,
            "has_failures": True,
            "headline": (
                f"{len(failed_gem)} cross-app entity sync conflict/failure(s) in GEM "
                f"({first_g.external_system})."
            ),
            "remediation_hint": (
                first_g.last_error_summary
                or "Review Global Entity Map sync status and reconcile external application."
            ),
        }
    if matched_count == 0 and not raw_events and not deliveries and not traces and not gem_entries:
        return {
            "severity": DiagnosisSeverity.INFO.value,
            "has_failures": False,
            "headline": "No matching records, traces, inbound events, or deliveries found.",
            "remediation_hint": (
                "Verify the identifier (trace ID, correlation ID, business key, or record ID)."
            ),
        }
    return {
        "severity": DiagnosisSeverity.HEALTHY.value,
        "has_failures": False,
        "headline": (
            f"Found {matched_count} record(s), {len(raw_events)} inbound event(s), "
            f"{len(traces)} trace(s), and {len(deliveries)} delivery receipt(s) with no failures."
        ),
        "remediation_hint": "All correlated records, inbound events, traces, and deliveries are healthy.",
    }


async def _search_entity_table(
    *,
    session: AsyncSession,
    metadata: MetaData,
    spec: EntityTableSpec,
    query: str,
    visibility_mode: PiiVisibilityMode,
    limit: int,
) -> list[tuple[EntityTableSpec, Mapping[str, object]]]:
    if spec.table_name is None or spec.table_name not in metadata.tables:
        return []
    allowed_cols = searchable_columns_for_visibility(spec, visibility_mode=visibility_mode)
    if not allowed_cols:
        return []
    table = metadata.tables[spec.table_name]
    present_cols = [col for col in allowed_cols if col in table.c]
    if not present_cols:
        return []

    predicates = build_default_filter_predicates(metadata, spec)

    pattern = escape_ilike(query)
    match_clauses = [table.c[col_name].ilike(pattern, escape="\\") for col_name in present_cols]
    stmt = select(table).where(*predicates, or_(*match_clauses)).limit(limit)
    rows = (await session.execute(stmt)).mappings().all()
    return [(spec, dict(r)) for r in rows]


async def _expand_related_records(
    *,
    session: AsyncSession,
    metadata: MetaData,
    specs_by_key: Mapping[str, EntityTableSpec],
    matched_pairs: Sequence[tuple[EntityTableSpec, Mapping[str, object]]],
    visibility_mode: PiiVisibilityMode,
) -> list[JsonValue]:
    """Batch-expand 1-hop EntityRelationshipSpec edges (zero N+1: 1 IN-query per edge)."""
    related_items: list[JsonValue] = []
    seen_keys: set[tuple[str, str]] = {
        (spec.entity_key, str(row.get(spec.id_column) or row.get(spec.primary_key) or ""))
        for spec, row in matched_pairs
    }
    pii_masked = visibility_mode is not PiiVisibilityMode.UNMASKED

    # Group non-null lookup values by (target_entity_key, target_column, rel_label, direction)
    edge_batches: dict[tuple[str, str, str, str], list[object]] = defaultdict(list)
    edge_seen_vals: dict[tuple[str, str, str, str], set[str]] = defaultdict(set)
    for spec, row in matched_pairs:
        pii_cols = {col.key for col in spec.columns if col.pii}
        for rel in spec.relationships:
            if pii_masked and rel.source_column in pii_cols:
                continue
            raw_val = row.get(rel.source_column)
            if raw_val is None:
                continue
            str_val = str(raw_val).strip()
            if not str_val:
                continue
            edge_key = (rel.target_entity_key, rel.target_column, rel.label, rel.direction.value)
            if str_val not in edge_seen_vals[edge_key]:
                edge_seen_vals[edge_key].add(str_val)
                edge_batches[edge_key].append(raw_val)

    for (
        target_entity_key,
        target_column,
        rel_label,
        direction_val,
    ), lookup_vals in edge_batches.items():
        if len(related_items) >= _MAX_TOTAL_RELATED:
            break
        target_spec = specs_by_key.get(target_entity_key)
        if (
            target_spec is None
            or target_spec.table_name is None
            or target_spec.table_name not in metadata.tables
        ):
            continue
        target_table = metadata.tables[target_spec.table_name]
        if target_column not in target_table.c:
            continue
        preds: list[ColumnElement[bool]] = [
            target_table.c[target_column].in_(lookup_vals[:50]),
            *build_default_filter_predicates(metadata, target_spec),
        ]
        remaining = _MAX_TOTAL_RELATED - len(related_items)
        edge_limit = min(_MAX_RELATED_PER_EDGE * len(lookup_vals), remaining)
        stmt = select(target_table).where(*preds).limit(edge_limit)
        for rel_row in (await session.execute(stmt)).mappings().all():
            rel_id = str(
                rel_row.get(target_spec.id_column) or rel_row.get(target_spec.primary_key) or ""
            )
            dedup = (target_spec.entity_key, rel_id)
            if dedup in seen_keys:
                continue
            seen_keys.add(dedup)
            serialized = serialize_entity_row(
                dict(rel_row), target_spec, visibility_mode=visibility_mode
            )
            related_items.append(
                {
                    "entity_key": target_spec.entity_key,
                    "label": target_spec.label,
                    "relationship_label": rel_label,
                    "direction": direction_val,
                    "record_id": rel_id,
                    "display_key": str(serialized.get(target_spec.primary_key) or rel_id),
                    "data": serialized,
                }
            )
            if len(related_items) >= _MAX_TOTAL_RELATED:
                break
    return related_items


class PlatformLineageSearchService:
    """Universal <2s Root-1 Global Support & 4-Stage Lineage Search Engine."""

    def __init__(
        self,
        *,
        db_provider: SessionProviderPort,
        entity_specs: Sequence[EntityTableSpec] = (),
        metadata: MetaData | None = None,
    ) -> None:
        self._db_provider = db_provider
        self._specs = tuple(entity_specs)
        self._specs_by_key: dict[str, EntityTableSpec] = {
            spec.entity_key.strip().lower(): spec for spec in self._specs
        }
        self._metadata = metadata if metadata is not None else Base.metadata

    async def search_lineage(
        self,
        *,
        query: str,
        visibility_mode: PiiVisibilityMode = PiiVisibilityMode.MASKED,
    ) -> Result[JsonDict, DomainError]:
        clean = query.strip()
        if not clean:
            return Result.fail(
                ValidationError(
                    code="EMPTY_LINEAGE_QUERY",
                    message="Search query 'q' must be non-empty.",
                    remediation_hint="Provide a trace ID, correlation ID, or business key.",
                )
            )

        async with self._db_provider.read_only_snapshot_session() as session:
            matched_pairs: list[tuple[EntityTableSpec, Mapping[str, object]]] = []
            for spec in self._specs:
                remaining = _MAX_TOTAL_MATCHED - len(matched_pairs)
                if remaining <= 0:
                    break
                hits = await _search_entity_table(
                    session=session,
                    metadata=self._metadata,
                    spec=spec,
                    query=clean,
                    visibility_mode=visibility_mode,
                    limit=min(_MAX_MATCHED_PER_ENTITY, remaining),
                )
                matched_pairs.extend(hits)

            matched_records: list[JsonValue] = []
            hop_keys: list[str] = [clean]
            trace_ids: list[str] = []

            for spec, row in matched_pairs:
                rec_id = str(row.get(spec.id_column) or row.get(spec.primary_key) or "")
                serialized = serialize_entity_row(row, spec, visibility_mode=visibility_mode)
                display_key = str(serialized.get(spec.primary_key) or rec_id)
                matched_records.append(
                    {
                        "entity_key": spec.entity_key,
                        "label": spec.label,
                        "record_id": rec_id,
                        "display_key": display_key,
                        "pii_protected": spec.pii_protected,
                        "data": serialized,
                    }
                )
                for candidate in (
                    rec_id,
                    str(row.get(spec.primary_key) or ""),
                    str(row.get("correlation_id") or ""),
                    str(row.get("temporal_workflow_id") or ""),
                ):
                    if candidate and candidate.strip() and candidate.strip() not in hop_keys:
                        hop_keys.append(candidate.strip())
                raw_tid = row.get("trace_id")
                if (
                    isinstance(raw_tid, str)
                    and raw_tid.strip()
                    and raw_tid.strip() not in trace_ids
                ):
                    trace_ids.append(raw_tid.strip())

            related_records = await _expand_related_records(
                session=session,
                metadata=self._metadata,
                specs_by_key=self._specs_by_key,
                matched_pairs=matched_pairs,
                visibility_mode=visibility_mode,
            )

            # GEM crosswalk lookup (batched per canonical_entity_type: zero N+1)
            gem_repo = SqlAlchemyGlobalEntityMapRepository(session)
            gem_entries = list(await gem_repo.search(query=clean, limit=_MAX_GEM_ENTRIES))
            seen_gem_ids = {g.id for g in gem_entries}
            rec_ids_by_canonical: dict[str, list[str]] = defaultdict(list)
            rec_ids_by_entity_key: dict[str, list[str]] = defaultdict(list)
            for spec, row in matched_pairs[:_MAX_TOTAL_MATCHED]:
                rec_id = str(row.get(spec.id_column) or "")
                if not rec_id:
                    continue
                if rec_id not in rec_ids_by_canonical[spec.canonical_entity_type]:
                    rec_ids_by_canonical[spec.canonical_entity_type].append(rec_id)
                if rec_id not in rec_ids_by_entity_key[spec.entity_key]:
                    rec_ids_by_entity_key[spec.entity_key].append(rec_id)

            for canonical_type, rec_ids in rec_ids_by_canonical.items():
                if len(gem_entries) >= _MAX_GEM_ENTRIES:
                    break
                gem_stmt = (
                    select(GlobalEntityMapRecord)
                    .where(
                        GlobalEntityMapRecord.entity_type == canonical_type,
                        GlobalEntityMapRecord.canonical_row_id.in_(rec_ids),
                    )
                    .limit(_MAX_GEM_ENTRIES - len(gem_entries))
                )
                for gem_rec in (await session.execute(gem_stmt)).scalars().all():
                    g = gem_entry_to_domain(gem_rec)
                    if g.id not in seen_gem_ids and len(gem_entries) < _MAX_GEM_ENTRIES:
                        seen_gem_ids.add(g.id)
                        gem_entries.append(g)
            for g in gem_entries:
                if g.last_trace_id and g.last_trace_id.strip() not in trace_ids:
                    trace_ids.append(g.last_trace_id.strip())

            # Trace record links for matched entity records (batched per entity_key: zero N+1)
            for entity_key, rec_ids in rec_ids_by_entity_key.items():
                trl_stmt = (
                    select(TraceRecordLinkRecord.trace_id)
                    .where(
                        TraceRecordLinkRecord.entity_key == entity_key,
                        TraceRecordLinkRecord.record_id.in_(rec_ids),
                    )
                    .order_by(TraceRecordLinkRecord.created_at_utc.desc())
                    .limit(_MAX_TRACES)
                )
                for tid_val in (await session.execute(trl_stmt)).scalars().all():
                    if tid_val and tid_val not in trace_ids:
                        trace_ids.append(tid_val)

            # Inbound RawEventAudit lookup (trace_id, correlation_id, or id)
            raw_lookup_keys = tuple(dict.fromkeys((*hop_keys[:20], *trace_ids[:10])))
            raw_stmt = (
                select(RawEventAuditRecord)
                .where(
                    or_(
                        RawEventAuditRecord.id.in_(raw_lookup_keys),
                        RawEventAuditRecord.trace_id.in_(raw_lookup_keys),
                        RawEventAuditRecord.correlation_id.in_(raw_lookup_keys),
                    )
                )
                .order_by(RawEventAuditRecord.received_at_utc.desc())
                .limit(_MAX_RAW_EVENTS)
            )
            raw_events = tuple(
                raw_event_audit_to_domain(rec)
                for rec in (await session.execute(raw_stmt)).scalars().all()
            )
            for ev in raw_events:
                if ev.trace_id and ev.trace_id.strip() not in trace_ids:
                    trace_ids.append(ev.trace_id.strip())
                if ev.correlation_id and ev.correlation_id.strip() not in hop_keys:
                    hop_keys.append(ev.correlation_id.strip())

            # Outbound DeliveryLedger lookup
            delivery_keys = tuple(dict.fromkeys((*hop_keys[:25], *trace_ids[:10])))
            delivery_repo = SqlAlchemyDeliveryLedgerRepository(session)
            deliveries = tuple(
                await delivery_repo.find_matching_queries(delivery_keys, limit=_MAX_DELIVERIES)
            )
            for dlv in deliveries:
                if dlv.trace_id and dlv.trace_id.strip() not in trace_ids:
                    trace_ids.append(dlv.trace_id.strip())

            # Strace trace lineage
            trace_repo = SqlAlchemyTraceRepository(session)
            traces_by_id: dict[str, TraceLineageItemDTO] = {}
            for tid in trace_ids[:5]:
                for item in await trace_repo.get_trace_lineage(tid):
                    traces_by_id[item.trace_id] = item
            if not traces_by_id:
                for item in await trace_repo.find_traces_by_correlation_id(
                    clean, limit=_MAX_TRACES
                ):
                    traces_by_id[item.trace_id] = item
                for item in await trace_repo.get_trace_lineage(clean):
                    traces_by_id[item.trace_id] = item
            traces = tuple(traces_by_id.values())[:_MAX_TRACES]

        diagnosis = _build_diagnosis(
            matched_count=len(matched_records),
            raw_events=raw_events,
            deliveries=deliveries,
            traces=traces,
            gem_entries=gem_entries,
        )

        return Result.ok(
            {
                "query": clean,
                "pii_masked": visibility_mode is not PiiVisibilityMode.UNMASKED,
                "matched_records": matched_records,
                "related_records": related_records,
                "raw_events": [
                    serialize_raw_event_lineage_dict(ev, visibility_mode=visibility_mode)
                    for ev in raw_events
                ],
                "traces": [serialize_trace_item(t) for t in traces],
                "deliveries": [
                    serialize_delivery_lineage_dict(d, visibility_mode=visibility_mode)
                    for d in deliveries
                ],
                "gem_entries": [serialize_gem_entry(g) for g in gem_entries],
                "workflow_links": [],
                "diagnosis": diagnosis,
            }
        )


__all__ = [
    "DiagnosisSeverity",
    "PlatformLineageSearchService",
    "searchable_columns_for_visibility",
]
