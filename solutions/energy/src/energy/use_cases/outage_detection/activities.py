"""Outage Detection Temporal escalation activities & unified Root-1 InboundBindingConfig handler."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta

import structlog
from temporalio import activity

from connectors.runtime.webhook_push import WebhookPushReceipt, WebhookPushTransportPort
from database import DatabaseError
from delivery_ledger.domain import DeliveryStatus
from energy.domain.catalog import (
    OUTAGE_TELEMETRY_INBOUND_EVENT_TYPE,
    OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY,
)
from energy.domain.models import (
    ENERGY_MODULE_NAME,
    EnergyEntity,
    InboundMeterEvent,
    MeterAssetRepositoryPort,
    MeterEvent,
    MeterEventCategory,
    MeterEventRepositoryPort,
    MeterEventSeverity,
    MeterEventStatus,
    MeterTopologySnapshot,
)
from energy.mappers.oms import (
    OMS_PAYLOAD_MAPPERS,
    OmsPayloadMapper,
    resolve_oms_payload_mapper,
    validate_oms_outages_batch,
)
from energy.mappers.outage_telemetry import (
    OUTAGE_IDENTITY_CONFLICT_CODE,
    parse_outage_payload_dict,
)
from energy.use_cases.outage_detection.workflow import (
    ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES,
    OutageEscalationChunkResult,
    OutageEscalationSweepInput,
)
from ingress import (
    InboundBindingConfig,
    InboundDisposition,
    InboundMessage,
    InboundOutcome,
)
from notification import AlertCategory, NotificationSeverity, notify
from security import scrub_string_value
from seedwork import (
    DomainError,
    JsonDict,
    ReadOnlyJsonValue,
    Result,
    unfreeze_json_mapping,
    utc_now,
)
from strace import TraceRecordLink
from temporal import ActivityQueueTarget, activity_tier
from temporal.errors import raise_temporal_for_domain_error

logger = structlog.get_logger(__name__)

_UPSERT_CHUNK_SIZE = 1000
_UNMAPPED_OMS_CHUNK_SIZE = 100
_OMS_PUBLISH_CONCURRENCY = 16
EVENT_OUTAGE_ESCALATED = "energy.outage.escalated"

_SEVERITY_RANK: dict[MeterEventSeverity, int] = {
    MeterEventSeverity.SINGLE_METER: 1,
    MeterEventSeverity.TRANSFORMER: 2,
    MeterEventSeverity.FEEDER: 3,
}


async def dispatch_outage_batch_to_oms(
    outages: tuple[MeterEvent, ...],
    *,
    oms_transport: WebhookPushTransportPort,
    idempotency_key: str,
    trace_id: str | None = None,
    correlation_id: str | None = None,
    cluster_ref_id: str | None = None,
    payload_mappers: Mapping[str, OmsPayloadMapper] = OMS_PAYLOAD_MAPPERS,
) -> Result[WebhookPushReceipt, DomainError]:
    """Validate outages, map via vendor-specific pure mapper, and post through Root-2 transport."""
    err = validate_oms_outages_batch(outages)
    if err is not None:
        return Result.fail(err)
    vendor_res = await oms_transport.resolve_active_vendor()
    if vendor_res.is_err:
        return Result.fail(vendor_res.unwrap_err())
    mapper_res = resolve_oms_payload_mapper(vendor_res.unwrap(), registry=payload_mappers)
    if mapper_res.is_err:
        return Result.fail(mapper_res.unwrap_err())
    entity_type, entity_id, payload = mapper_res.unwrap()(
        outages,
        cluster_ref_id=cluster_ref_id,
    )
    return await oms_transport.post_payload(
        entity_type=entity_type,
        entity_id=entity_id,
        record_count=len(outages),
        payload=payload,
        idempotency_key=idempotency_key,
        trace_id=trace_id,
        correlation_id=correlation_id,
    )


def _extract_outage_vendor(msg: InboundMessage) -> str | None:
    raw = msg.payload.get("hes_vendor")
    if isinstance(raw, str) and raw.strip():
        return raw.strip().lower()
    return None


def _resolve_outage_group(record: MeterEvent, *, single_id: str) -> tuple[str, str | None, bool]:
    """Group outage meter events by feeder_id, else transformer_id, else single-meter key."""
    if record.feeder_id and record.feeder_id.strip():
        feeder = record.feeder_id.strip()
        return (f"feeder:{feeder}", feeder, True)
    if record.transformer_id and record.transformer_id.strip():
        xfmr = record.transformer_id.strip()
        return (f"xfmr:{xfmr}", xfmr, True)
    return (f"single:{single_id}", None, False)


def _canonical_outage_members_csv(records: Sequence[MeterEvent], *, use_external_id: bool) -> str:
    return ",".join(
        sorted(
            json.dumps(
                (
                    r.external_event_id if use_external_id else r.id,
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
    )


def _build_oms_idempotency_key(
    *,
    namespace: str,
    group_key: str,
    records: Sequence[MeterEvent],
    use_external_id: bool,
) -> str:
    """Build deterministic state-digest OMS idempotency key strictly bounded <= 256 chars."""
    members_csv = _canonical_outage_members_csv(records, use_external_id=use_external_id)
    digest_material = f"{group_key}:{members_csv}" if use_external_id else members_csv
    digest_len = 24 if use_external_id else 16
    member_digest = hashlib.sha256(digest_material.encode("utf-8")).hexdigest()[:digest_len]
    candidate = f"{namespace}:{group_key}:{member_digest}"
    if len(candidate) <= 256:
        return candidate
    overflow_hash = hashlib.sha256(candidate.encode("utf-8")).hexdigest()[:32]
    return f"{namespace[:48]}:{group_key[:64]}:{member_digest}:{overflow_hash}"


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


def _meter_event_summary(record: MeterEvent) -> str:
    location = record.feeder_id or record.transformer_id or record.meter_serial
    return f"{record.severity.value} · {location}"


class OutageEscalationActivities:
    """Outage Detection activities: scheduled OMS escalation sweeps & unified real-time ingress."""

    def __init__(
        self,
        *,
        meter_event_repo: MeterEventRepositoryPort,
        oms_transport: WebhookPushTransportPort,
        meter_asset_repo: MeterAssetRepositoryPort | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._meter_event_repo = meter_event_repo
        self._oms_transport = oms_transport
        self._meter_asset_repo = meter_asset_repo
        self._clock: Callable[[], datetime] = clock or utc_now

    # --- Real-Time Outage Telemetry (Unified Root-1 Platform Ingress: Kafka / Webhook / API) ---

    def build_inbound_binding(self) -> InboundBindingConfig:
        """Build the single Root-1 InboundBindingConfig for real-time Last-Gasp outage telemetry."""
        return InboundBindingConfig(
            handler_key=OUTAGE_TELEMETRY_INBOUND_HANDLER_KEY,
            module_name=ENERGY_MODULE_NAME,
            event_type=OUTAGE_TELEMETRY_INBOUND_EVENT_TYPE,
            process_batch=self.process_outage_batch,
            extract_correlation_key=None,
            extract_vendor=_extract_outage_vendor,
            reject_quarantined_on_stream=True,
        )

    async def process_outage_batch(
        self, messages: Sequence[InboundMessage]
    ) -> tuple[InboundOutcome, ...]:
        """Validate, deduplicate, enrich topology, bulk upsert, and fan-out open outages to OMS."""
        if not messages:
            return ()

        outcomes: list[InboundOutcome | None] = [None] * len(messages)
        merged: dict[str, InboundMeterEvent] = {}
        ext_id_to_indices: dict[str, list[int]] = defaultdict(list)

        for idx, msg in enumerate(messages):
            parsed_res = parse_outage_payload_dict(msg.payload)
            if parsed_res.is_err:
                err = parsed_res.unwrap_err()
                logger.error(
                    "outage_telemetry_payload_rejected",
                    trace_id=msg.trace_id,
                    correlation_id=msg.external_correlation_id,
                    error_code=err.code,
                    error=scrub_string_value(err.message),
                )
                outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=err.code,
                    remediation_hint=scrub_string_value(err.message),
                )
                continue
            ev = parsed_res.unwrap()
            existing = merged.get(ev.external_event_id)
            if existing is None:
                merged[ev.external_event_id] = ev
                ext_id_to_indices[ev.external_event_id].append(idx)
                continue
            if (
                existing.event_category is not ev.event_category
                or existing.meter_serial != ev.meter_serial
                or existing.hes_vendor != ev.hes_vendor
            ):
                logger.error(
                    "outage_telemetry_identity_conflict",
                    trace_id=msg.trace_id,
                    external_event_id=ev.external_event_id,
                    existing_meter_serial=existing.meter_serial,
                    incoming_meter_serial=ev.meter_serial,
                )
                outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.QUARANTINED,
                    quarantine_code=OUTAGE_IDENTITY_CONFLICT_CODE,
                    remediation_hint=(
                        f"Conflicting meter_serial/vendor for external_outage_id "
                        f"'{ev.external_event_id}' within batch."
                    ),
                )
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
            ext_id_to_indices[ev.external_event_id].append(idx)

        deduped_events = list(merged.values())
        if not deduped_events:
            return tuple(
                out or InboundOutcome(disposition=InboundDisposition.QUARANTINED)
                for out in outcomes
            )

        def _retry_all_valid(hint: str) -> tuple[InboundOutcome, ...]:
            return tuple(
                out
                if out is not None
                else InboundOutcome(
                    disposition=InboundDisposition.RETRYABLE_ERROR,
                    remediation_hint=hint,
                )
                for out in outcomes
            )

        # 1. Topology enrichment from MeterAssetRepositoryPort (single bulk query)
        serials_needing_topo = sorted(
            {
                ev.meter_serial
                for ev in deduped_events
                if ev.service_point_id is None or ev.transformer_id is None or ev.feeder_id is None
            }
        )
        topology_map: Mapping[str, MeterTopologySnapshot] = {}
        if serials_needing_topo and self._meter_asset_repo is not None:
            try:
                topology_map = await self._meter_asset_repo.get_current_topology_by_serials(
                    serials_needing_topo
                )
            except DatabaseError as exc:
                logger.exception(
                    "outage_telemetry_topology_lookup_failed",
                    serial_count=len(serials_needing_topo),
                    error=scrub_string_value(str(exc)),
                )
                return _retry_all_valid("Retry once PostgreSQL connectivity recovers.")

        # 2. Build canonical MeterEvent records preserving each message's trace_id
        records: list[MeterEvent] = []
        for ev in deduped_events:
            first_msg = messages[ext_id_to_indices[ev.external_event_id][0]]
            topo = topology_map.get(ev.meter_serial)
            enriched = (
                InboundMeterEvent(
                    external_event_id=ev.external_event_id,
                    meter_serial=ev.meter_serial,
                    hes_vendor=ev.hes_vendor,
                    detected_at_utc=ev.detected_at_utc,
                    event_category=ev.event_category,
                    event_type_code=ev.event_type_code,
                    severity=ev.severity,
                    service_point_id=ev.service_point_id or topo.service_point_code,
                    transformer_id=ev.transformer_id or topo.transformer_id,
                    feeder_id=ev.feeder_id or topo.feeder_id,
                    details_json=ev.details_json,
                )
                if topo is not None
                else ev
            )
            event_res = MeterEvent.from_inbound(enriched, trace_id=first_msg.trace_id)
            if event_res.is_err:
                ev_err = event_res.unwrap_err()
                logger.error(
                    "outage_telemetry_meter_event_build_failed",
                    external_event_id=enriched.external_event_id,
                    error_code=ev_err.code,
                    error=scrub_string_value(ev_err.message),
                )
                return _retry_all_valid(ev_err.remediation_hint or ev_err.message)
            records.append(event_res.unwrap())

        # 3. Bulk upsert into PostgreSQL in bounded chunks
        persisted_list: list[MeterEvent] = []
        for start in range(0, len(records), _UPSERT_CHUNK_SIZE):
            chunk = records[start : start + _UPSERT_CHUNK_SIZE]
            upsert_res = await self._meter_event_repo.bulk_upsert(chunk)
            if upsert_res.is_err:
                upsert_err = upsert_res.unwrap_err()
                logger.error(
                    "outage_telemetry_bulk_upsert_failed",
                    batch_size=len(chunk),
                    error_code=upsert_err.code,
                    error=scrub_string_value(upsert_err.message),
                )
                return _retry_all_valid(upsert_err.remediation_hint or upsert_err.message)
            persisted_list.extend(upsert_res.unwrap())

        # 4. Group open outages by feeder/transformer (chunk unmapped singles) & fan-out to OMS
        open_outages = [rec for rec in persisted_list if rec.status is MeterEventStatus.OPEN]
        grouped: dict[str, list[MeterEvent]] = defaultdict(list)
        cluster_refs: dict[str, str | None] = {}
        unmapped_singles: list[MeterEvent] = []
        for rec in open_outages:
            gkey, cref, _is_topo = _resolve_outage_group(rec, single_id=rec.external_event_id)
            if cref is None:
                unmapped_singles.append(rec)
            else:
                grouped[gkey].append(rec)
                cluster_refs[gkey] = cref

        publish_work: list[tuple[str, str | None, tuple[MeterEvent, ...]]] = [
            (
                gkey,
                cluster_refs[gkey],
                tuple(sorted(recs, key=lambda r: r.external_event_id)),
            )
            for gkey, recs in sorted(grouped.items())
        ]
        unmapped_singles.sort(key=lambda r: r.external_event_id)
        for start in range(0, len(unmapped_singles), _UNMAPPED_OMS_CHUNK_SIZE):
            publish_work.append(
                ("singles", None, tuple(unmapped_singles[start : start + _UNMAPPED_OMS_CHUNK_SIZE]))
            )

        sem = asyncio.Semaphore(_OMS_PUBLISH_CONCURRENCY)

        async def _publish_one(
            gkey: str, cref: str | None, batch_recs: tuple[MeterEvent, ...]
        ) -> DomainError | None:
            async with sem:
                rep_msg = messages[ext_id_to_indices[batch_recs[0].external_event_id][0]]
                pub_res = await dispatch_outage_batch_to_oms(
                    batch_recs,
                    oms_transport=self._oms_transport,
                    idempotency_key=_build_oms_idempotency_key(
                        namespace="oms:rt",
                        group_key=gkey,
                        records=batch_recs,
                        use_external_id=True,
                    ),
                    trace_id=rep_msg.trace_id,
                    correlation_id=rep_msg.external_correlation_id,
                    cluster_ref_id=cref,
                )
                if pub_res.is_err:
                    err = pub_res.unwrap_err()
                    logger.error(
                        "outage_telemetry_oms_publish_failed",
                        trace_id=rep_msg.trace_id,
                        group_key=gkey,
                        group_size=len(batch_recs),
                        error_code=err.code,
                        error=scrub_string_value(err.message),
                    )
                    return err
                return None

        if publish_work:
            pub_errors = await asyncio.gather(
                *(_publish_one(gk, cref, recs) for gk, cref, recs in publish_work)
            )
            first_err = next((err for err in pub_errors if err is not None), None)
            if first_err is not None:
                return _retry_all_valid(first_err.remediation_hint or first_err.message)

        # 5. Build per-message PROCESSED outcomes + TraceRecordLinks for Root-1 observability
        completed_at = self._clock().astimezone(UTC)
        persisted_by_ext = {rec.external_event_id: rec for rec in persisted_list}
        for ext_id, indices in ext_id_to_indices.items():
            persisted_rec = persisted_by_ext.get(ext_id)
            for idx in indices:
                msg = messages[idx]
                links = (
                    (
                        TraceRecordLink.create(
                            trace_id=msg.trace_id,
                            entity_key=EnergyEntity.METER_EVENT.explorer_key,
                            record_id=persisted_rec.id,
                            display_key=persisted_rec.external_event_id,
                            secondary_key=persisted_rec.meter_serial,
                            summary=_meter_event_summary(persisted_rec),
                            status=persisted_rec.status.value,
                            delivery_status=(
                                DeliveryStatus.DELIVERED.value
                                if persisted_rec.status is MeterEventStatus.OPEN
                                else None
                            ),
                            created_at_utc=completed_at,
                        ),
                    )
                    if persisted_rec is not None
                    else ()
                )
                outcomes[idx] = InboundOutcome(
                    disposition=InboundDisposition.PROCESSED,
                    record_links=links,
                )

        return tuple(
            out or InboundOutcome(disposition=InboundDisposition.PROCESSED) for out in outcomes
        )

    # --- Scheduled Overdue Outage Escalation Sweep (Temporal Activity) ---

    @activity_tier(ActivityQueueTarget.CRITICAL)
    @activity.defn(name=ACTIVITY_SWEEP_OVERDUE_OPEN_OUTAGES)
    async def sweep_overdue_open_outages(
        self, cmd: OutageEscalationSweepInput
    ) -> OutageEscalationChunkResult:
        """Two-phase escalation: lease claim -> per-group OMS publish -> confirm (release on fail)."""
        now_utc = self._clock()
        older_than_utc = now_utc - timedelta(seconds=cmd.escalation_threshold_seconds)
        lease_expires_at_utc = now_utc + timedelta(seconds=cmd.lease_seconds)
        default_wf_id = f"outage-escalation-sweep:{now_utc.isoformat()}"
        workflow_id = (
            (activity.info().workflow_id or default_wf_id)
            if activity.in_activity()
            else default_wf_id
        )

        claim_res = await self._meter_event_repo.claim_overdue_open_events(
            older_than_utc=older_than_utc,
            escalation_workflow_id=workflow_id,
            now_utc=now_utc,
            lease_expires_at_utc=lease_expires_at_utc,
            event_category=MeterEventCategory.OUTAGE,
            limit=cmd.batch_limit,
        )
        if claim_res.is_err:
            raise_temporal_for_domain_error(claim_res.unwrap_err())

        claimed = claim_res.unwrap()
        if not claimed:
            return OutageEscalationChunkResult(
                claimed_count=0,
                feeder_groups_escalated=0,
                single_outages_escalated=0,
            )

        grouped: dict[str, list[MeterEvent]] = defaultdict(list)
        cluster_refs: dict[str, str | None] = {}
        is_topology_group: dict[str, bool] = {}

        for record in claimed:
            group_key, cluster_ref, is_group = _resolve_outage_group(record, single_id=record.id)
            grouped[group_key].append(record)
            cluster_refs[group_key] = cluster_ref
            is_topology_group[group_key] = is_group

        ordered_groups = sorted(grouped.items())
        feeder_groups = 0
        single_outages = 0

        for idx, (group_key, raw_records) in enumerate(ordered_groups):
            records = sorted(raw_records, key=lambda r: (r.external_event_id, r.id))
            if activity.in_activity():
                activity.heartbeat(f"group:{idx}/{len(ordered_groups)}")
            pub_res = await dispatch_outage_batch_to_oms(
                tuple(records),
                oms_transport=self._oms_transport,
                idempotency_key=_build_oms_idempotency_key(
                    namespace=f"oms:esc:{workflow_id}",
                    group_key=group_key,
                    records=records,
                    use_external_id=False,
                ),
                correlation_id=workflow_id,
                cluster_ref_id=cluster_refs[group_key],
            )
            if pub_res.is_err:
                pub_err = pub_res.unwrap_err()
                logger.error(
                    "outage_escalation_oms_publish_failed",
                    workflow_id=workflow_id,
                    correlation_id=workflow_id,
                    group_key=group_key,
                    error_code=pub_err.code,
                    error=scrub_string_value(pub_err.message),
                )
                unconfirmed_ids = [
                    rec.id for _, rem_records in ordered_groups[idx:] for rec in rem_records
                ]
                rel_res = await self._meter_event_repo.release_escalation_claim(
                    event_ids=unconfirmed_ids,
                    escalation_workflow_id=workflow_id,
                )
                if rel_res.is_err:
                    logger.error(
                        "outage_escalation_release_failed",
                        workflow_id=workflow_id,
                        correlation_id=workflow_id,
                        error_code=rel_res.unwrap_err().code,
                        error=scrub_string_value(rel_res.unwrap_err().message),
                    )
                raise_temporal_for_domain_error(pub_err)

            confirm_res = await self._meter_event_repo.confirm_escalated(
                event_ids=[r.id for r in records],
                escalation_workflow_id=workflow_id,
                escalated_at_utc=self._clock(),
            )
            if confirm_res.is_err:
                remaining_ids = [
                    rec.id for _, rem_records in ordered_groups[idx + 1 :] for rec in rem_records
                ]
                if remaining_ids:
                    rel_res = await self._meter_event_repo.release_escalation_claim(
                        event_ids=remaining_ids,
                        escalation_workflow_id=workflow_id,
                    )
                    if rel_res.is_err:
                        logger.error(
                            "outage_escalation_release_after_confirm_failed",
                            workflow_id=workflow_id,
                            correlation_id=workflow_id,
                            error_code=rel_res.unwrap_err().code,
                            error=rel_res.unwrap_err().message,
                        )
                raise_temporal_for_domain_error(confirm_res.unwrap_err())

            confirmed_count = confirm_res.unwrap()
            if confirmed_count > 0:
                if is_topology_group[group_key]:
                    feeder_groups += 1
                else:
                    single_outages += confirmed_count
                cluster_ref = cluster_refs[group_key]
                asset_label = "Transformer" if group_key.startswith("xfmr:") else "Feeder"
                await notify(
                    event_type=EVENT_OUTAGE_ESCALATED,
                    title=(
                        f"{asset_label} outage escalated: {cluster_ref} ({confirmed_count} meters)"
                        if cluster_ref
                        else f"Outage escalated ({confirmed_count} meter)"
                    ),
                    message=(
                        f"Confirmed OMS escalation for {confirmed_count} overdue outage(s) "
                        f"under group '{group_key}'."
                    ),
                    severity=(
                        NotificationSeverity.CRITICAL
                        if is_topology_group[group_key]
                        else NotificationSeverity.HIGH
                    ),
                    category=AlertCategory.OUTAGE,
                    details={
                        "group_key": group_key,
                        "cluster_ref": cluster_ref or "",
                        "confirmed_count": confirmed_count,
                    },
                )

        logger.info(
            "overdue_outages_escalated",
            workflow_id=workflow_id,
            correlation_id=workflow_id,
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )
        return OutageEscalationChunkResult(
            claimed_count=len(claimed),
            feeder_groups_escalated=feeder_groups,
            single_outages_escalated=single_outages,
        )


__all__ = ["OutageEscalationActivities", "dispatch_outage_batch_to_oms"]
