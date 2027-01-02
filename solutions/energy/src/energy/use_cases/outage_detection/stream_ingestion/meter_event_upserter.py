"""Deduplication, topology enrichment, chunked MeterEvent upsert, and concurrent OMS fan-out."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC

import structlog

from database import DatabaseError
from energy.domain.models import (
    InboundMeterEvent,
    MeterAssetRepositoryPort,
    MeterEvent,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
)
from energy.use_cases.outage_detection.oms_gateway import OmsPublisherPort
from pubsub import ReceivedMessage
from security import scrub_string_value
from seedwork import DomainError, JsonDict, ReadOnlyJsonValue, TransientError, unfreeze_json_mapping

logger = structlog.get_logger(__name__)

_UPSERT_CHUNK_SIZE = 1000
_UNMAPPED_OMS_CHUNK_SIZE = 100
_OMS_PUBLISH_CONCURRENCY = 16

_SEVERITY_RANK: dict[MeterEventSeverity, int] = {
    MeterEventSeverity.SINGLE_METER: 1,
    MeterEventSeverity.TRANSFORMER: 2,
    MeterEventSeverity.FEEDER: 3,
}


def _merge_inbound_details(
    existing: Mapping[str, ReadOnlyJsonValue] | None,
    incoming: Mapping[str, ReadOnlyJsonValue] | None,
) -> JsonDict | None:
    if existing is None and incoming is None:
        return None
    if existing is None:
        return unfreeze_json_mapping(incoming) if incoming is not None else None
    if incoming is None:
        return unfreeze_json_mapping(existing)
    merged = unfreeze_json_mapping(existing)
    merged.update(unfreeze_json_mapping(incoming))
    return merged


def deduplicate_events(
    entries: Sequence[tuple[ReceivedMessage, InboundMeterEvent]],
    *,
    correlation_id: str | None = None,
) -> tuple[list[InboundMeterEvent], list[str]]:
    """Merge duplicate external_event_id messages; return reject ack_tokens for identity conflicts."""
    merged: dict[str, InboundMeterEvent] = {}
    conflicting_tokens: list[str] = []
    for msg, ev in entries:
        existing = merged.get(ev.external_event_id)
        if existing is None:
            merged[ev.external_event_id] = ev
            continue
        if (
            existing.event_category is not ev.event_category
            or existing.meter_serial != ev.meter_serial
            or existing.hes_vendor != ev.hes_vendor
        ):
            logger.error(
                "outage_telemetry_identity_conflict",
                correlation_id=correlation_id,
                message_id=msg.message_id,
                topic=msg.topic,
                external_event_id=ev.external_event_id,
                existing_meter_serial=existing.meter_serial,
                incoming_meter_serial=ev.meter_serial,
                existing_hes_vendor=existing.hes_vendor,
                incoming_hes_vendor=ev.hes_vendor,
            )
            conflicting_tokens.append(msg.ack_token)
            continue
        higher_sev = (
            ev.severity
            if _SEVERITY_RANK[ev.severity] > _SEVERITY_RANK[existing.severity]
            else existing.severity
        )
        merged[ev.external_event_id] = InboundMeterEvent(
            external_event_id=existing.external_event_id,
            meter_serial=existing.meter_serial,
            hes_vendor=existing.hes_vendor,
            detected_at_utc=min(existing.detected_at_utc, ev.detected_at_utc),
            event_category=existing.event_category,
            event_type_code=ev.event_type_code or existing.event_type_code,
            severity=higher_sev,
            service_point_id=ev.service_point_id or existing.service_point_id,
            transformer_id=ev.transformer_id or existing.transformer_id,
            feeder_id=ev.feeder_id or existing.feeder_id,
            details_json=_merge_inbound_details(existing.details_json, ev.details_json),
        )
    return list(merged.values()), conflicting_tokens


def _group_outage_key(record: MeterEvent) -> tuple[str, str | None]:
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr)
    return (f"single:{record.external_event_id}", None)


def _deterministic_group_idempotency_key(group_key: str, records: Sequence[MeterEvent]) -> str:
    canonical_members = sorted(
        json.dumps(
            (
                r.external_event_id,
                r.severity.value,
                r.status.value,
                r.event_type_code or "",
                r.service_point_id or "",
                r.transformer_id or "",
                r.feeder_id or "",
                r.detected_at_utc.astimezone(UTC).isoformat(),
            ),
            separators=(",", ":"),
        )
        for r in records
    )
    digest = hashlib.sha256(f"{group_key}:{','.join(canonical_members)}".encode()).hexdigest()[:24]
    candidate = f"oms:rt:{group_key}:{digest}"
    if len(candidate) <= 256:
        return candidate
    group_hash = hashlib.sha256(group_key.encode("utf-8")).hexdigest()[:16]
    return f"oms:rt:{group_key[:180]}:{group_hash}:{digest}"


async def enrich_and_build_meter_events(
    deduped_events: Sequence[InboundMeterEvent],
    *,
    meter_asset_repo: MeterAssetRepositoryPort,
    correlation_id: str | None,
    trace_id: str | None = None,
) -> tuple[list[MeterEvent], DomainError | None]:
    """Enrich missing feeder/transformer topology from MeterAsset and build MeterEvents."""
    serials_needing_topology = sorted(
        {
            ev.meter_serial
            for ev in deduped_events
            if ev.service_point_id is None or ev.transformer_id is None or ev.feeder_id is None
        }
    )
    try:
        topology_map = (
            await meter_asset_repo.get_current_topology_by_serials(serials_needing_topology)
            if serials_needing_topology
            else {}
        )
    except DatabaseError as exc:
        logger.exception(
            "outage_telemetry_topology_lookup_failed",
            trace_id=trace_id,
            correlation_id=correlation_id,
            serial_count=len(serials_needing_topology),
            error=scrub_string_value(str(exc)),
        )
        return (
            [],
            TransientError(
                code="TOPOLOGY_LOOKUP_FAILED",
                message=f"Meter topology lookup failed: {scrub_string_value(str(exc))}",
                remediation_hint="Retry once PostgreSQL connectivity recovers.",
            ),
        )

    records: list[MeterEvent] = []
    for event in deduped_events:
        topo = topology_map.get(event.meter_serial)
        enriched = (
            InboundMeterEvent(
                external_event_id=event.external_event_id,
                meter_serial=event.meter_serial,
                hes_vendor=event.hes_vendor,
                detected_at_utc=event.detected_at_utc,
                event_category=event.event_category,
                event_type_code=event.event_type_code,
                severity=event.severity,
                service_point_id=event.service_point_id or topo.service_point_code,
                transformer_id=event.transformer_id or topo.transformer_id,
                feeder_id=event.feeder_id or topo.feeder_id,
                details_json=event.details_json,
            )
            if topo is not None
            else event
        )
        event_res = MeterEvent.from_inbound(enriched, trace_id=trace_id)
        if event_res.is_err:
            ev_err = event_res.unwrap_err()
            logger.error(
                "outage_telemetry_meter_event_build_failed",
                correlation_id=correlation_id,
                external_event_id=enriched.external_event_id,
                error_code=ev_err.code,
                error=scrub_string_value(ev_err.message),
            )
            return ([], ev_err)
        records.append(event_res.unwrap())
    return (records, None)


async def bulk_upsert_meter_events(
    records: Sequence[MeterEvent],
    *,
    meter_event_repo: MeterEventRepositoryPort,
    correlation_id: str | None,
) -> tuple[tuple[MeterEvent, ...], DomainError | None]:
    """Upsert MeterEvent records directly into PostgreSQL in bounded chunks."""
    persisted_list: list[MeterEvent] = []
    for idx in range(0, len(records), _UPSERT_CHUNK_SIZE):
        chunk = records[idx : idx + _UPSERT_CHUNK_SIZE]
        upsert_res = await meter_event_repo.bulk_upsert(chunk)
        if upsert_res.is_err:
            upsert_err = upsert_res.unwrap_err()
            logger.error(
                "outage_telemetry_bulk_upsert_failed",
                correlation_id=correlation_id,
                batch_size=len(chunk),
                error_code=upsert_err.code,
                error=scrub_string_value(upsert_err.message),
            )
            return ((), upsert_err)
        persisted_list.extend(upsert_res.unwrap())
    return (tuple(persisted_list), None)


async def publish_open_outages_to_oms(
    persisted: Sequence[MeterEvent],
    *,
    oms_publisher: OmsPublisherPort,
    correlation_id: str | None,
    trace_id: str | None = None,
) -> tuple[int, DomainError | None]:
    """Group open outages by feeder/transformer, chunk unmapped singles, and fan-out with semaphore."""
    open_outages = [rec for rec in persisted if rec.status is MeterEventStatus.OPEN]

    grouped: dict[str, list[MeterEvent]] = defaultdict(list)
    cluster_refs: dict[str, str | None] = {}
    unmapped_singles: list[MeterEvent] = []
    for rec in open_outages:
        group_key, cluster_ref = _group_outage_key(rec)
        if cluster_ref is None:
            unmapped_singles.append(rec)
        else:
            grouped[group_key].append(rec)
            cluster_refs[group_key] = cluster_ref

    publish_work: list[tuple[str, str | None, tuple[MeterEvent, ...]]] = [
        (
            group_key,
            cluster_refs[group_key],
            tuple(sorted(group_records, key=lambda r: r.external_event_id)),
        )
        for group_key, group_records in sorted(grouped.items())
    ]
    unmapped_singles.sort(key=lambda r: r.external_event_id)
    for start in range(0, len(unmapped_singles), _UNMAPPED_OMS_CHUNK_SIZE):
        single_chunk = tuple(unmapped_singles[start : start + _UNMAPPED_OMS_CHUNK_SIZE])
        publish_work.append(("singles", None, single_chunk))

    sem = asyncio.Semaphore(_OMS_PUBLISH_CONCURRENCY)

    async def _publish_one(
        group_key: str, cluster_ref: str | None, batch_records: tuple[MeterEvent, ...]
    ) -> tuple[DomainError | None, int]:
        async with sem:
            pub_res = await oms_publisher.publish_outages(
                batch_records,
                idempotency_key=_deterministic_group_idempotency_key(group_key, batch_records),
                trace_id=trace_id,
                correlation_id=correlation_id,
                cluster_ref_id=cluster_ref,
            )
            if pub_res.is_err:
                err = pub_res.unwrap_err()
                logger.error(
                    "outage_telemetry_oms_publish_failed",
                    correlation_id=correlation_id,
                    group_key=group_key,
                    group_size=len(batch_records),
                    error_code=err.code,
                    error=scrub_string_value(err.message),
                )
                return (err, 0)
            return (None, pub_res.unwrap().published_count)

    outcomes = (
        await asyncio.gather(*(_publish_one(gk, cref, recs) for gk, cref, recs in publish_work))
        if publish_work
        else []
    )
    published_count = sum(cnt for err, cnt in outcomes if err is None)
    first_err = next((err for err, _ in outcomes if err is not None), None)
    return (published_count, first_err)


__all__ = [
    "bulk_upsert_meter_events",
    "deduplicate_events",
    "enrich_and_build_meter_events",
    "publish_open_outages_to_oms",
]
