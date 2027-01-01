"""PostgreSQL-parity in-memory repository adapters for simulator & outage burst verification."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime

from delivery_ledger import (
    DeliveryClaimOutcome,
    DeliveryClaimResult,
    DeliveryLedgerEntry,
    DeliveryStatus,
    IdempotencyPayloadMismatchError,
)
from energy.domain.models import (
    BatchManifest,
    BatchStatus,
    MeterAsset,
    MeterAssetVeeSnapshot,
    MeterEvent,
    MeterEventCategory,
    MeterEventSeverity,
    MeterEventStatus,
    MeterTopologySnapshot,
)
from entity_map.testing import InMemoryGlobalEntityMapRepository
from seedwork import (
    ConflictError,
    DomainError,
    JsonDict,
    NotFoundError,
    OpsPage,
    ReadOnlyJsonValue,
    Result,
    ValidationError,
    unfreeze_json_mapping,
)

_SEVERITY_RANK: dict[MeterEventSeverity, int] = {
    MeterEventSeverity.SINGLE_METER: 1,
    MeterEventSeverity.TRANSFORMER: 2,
    MeterEventSeverity.FEEDER: 3,
}

_ALLOWED_BATCH_TRANSITIONS: dict[BatchStatus, frozenset[BatchStatus]] = {
    BatchStatus.RECEIVED: frozenset(
        {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
    ),
    BatchStatus.FAILED: frozenset({BatchStatus.PROCESSING}),
    BatchStatus.PROCESSING: frozenset(
        {BatchStatus.PROCESSING, BatchStatus.NORMALIZED, BatchStatus.FAILED}
    ),
    BatchStatus.NORMALIZED: frozenset({BatchStatus.DELIVERED}),
    BatchStatus.DELIVERED: frozenset(),
}

_COMPACT_PAYLOAD_SENTINEL: JsonDict = {"_compact_omitted": True}


def _require_aware_utc(ts: datetime, *, field_name: str) -> Result[datetime, DomainError]:
    if ts.tzinfo is None or ts.utcoffset() is None:
        return Result.fail(
            ValidationError(
                code="NAIVE_TIMESTAMP",
                message=f"{field_name} must be timezone-aware UTC.",
                remediation_hint="Attach explicit UTC tzinfo before calling repository methods.",
            )
        )
    return Result.ok(ts.astimezone(UTC))


def _strip_optional(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


class InMemoryMeterAssetStore:
    """PostgreSQL-parity in-memory ``MeterAssetRepositoryPort`` with SCD-2 ordering invariants."""

    def __init__(self, assets: Sequence[MeterAsset] = ()) -> None:
        self._by_serial: dict[str, list[MeterAsset]] = {}
        self._by_id: set[str] = set()
        for asset in assets:
            self._by_serial.setdefault(asset.meter_serial.strip(), []).append(asset)
            self._by_id.add(asset.id)

    async def get_current_by_serial(self, meter_serial: str) -> MeterAsset | None:
        versions = self._by_serial.get(meter_serial.strip(), [])
        for asset in reversed(versions):
            if asset.is_current:
                return asset
        return None

    async def get_current_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterAsset]:
        found: dict[str, MeterAsset] = {}
        for serial in meter_serials:
            cleaned = serial.strip()
            asset = await self.get_current_by_serial(cleaned)
            if asset is not None:
                found[cleaned] = asset
        return found

    async def get_effective_at(self, meter_serial: str, at_utc: datetime) -> MeterAsset | None:
        at_res = _require_aware_utc(at_utc, field_name="at_utc")
        if at_res.is_err:
            raise ValueError(at_res.unwrap_err().message)
        target = at_res.unwrap()
        versions = sorted(
            self._by_serial.get(meter_serial.strip(), []),
            key=lambda a: a.effective_from_utc,
            reverse=True,
        )
        for asset in versions:
            if asset.effective_from_utc <= target and (
                asset.effective_to_utc is None or target < asset.effective_to_utc
            ):
                return asset
        return None

    async def upsert_scd2(self, asset: MeterAsset) -> Result[MeterAsset, DomainError]:
        eff_res = _require_aware_utc(asset.effective_from_utc, field_name="effective_from_utc")
        if eff_res.is_err:
            return Result.fail(eff_res.unwrap_err())
        if asset.id in self._by_id:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_METER_ASSET_ID",
                    message=f"MeterAsset id '{asset.id}' already exists.",
                    remediation_hint="Generate a fresh asset ID for each SCD-2 version.",
                )
            )
        serial = asset.meter_serial.strip()
        versions = self._by_serial.setdefault(serial, [])
        for idx, existing in enumerate(versions):
            if existing.is_current:
                if existing.has_same_business_state(asset):
                    return Result.ok(existing)
                if asset.effective_from_utc <= existing.effective_from_utc:
                    return Result.fail(
                        ValidationError(
                            code="INVALID_SCD2_TRANSITION",
                            message=(
                                f"New MeterAsset version for '{serial}' must have "
                                "effective_from_utc strictly greater than current version."
                            ),
                            remediation_hint="Provide a strictly newer UTC effective_from_utc timestamp.",
                        )
                    )
                versions[idx] = replace(
                    existing,
                    is_current=False,
                    effective_to_utc=asset.effective_from_utc,
                )
        versions.append(asset)
        self._by_id.add(asset.id)
        return Result.ok(asset)

    async def list_vee_snapshots_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Sequence[MeterAssetVeeSnapshot]:
        snapshots: list[MeterAssetVeeSnapshot] = []
        wanted = {s.strip() for s in meter_serials if s.strip()}
        for serial in sorted(wanted):
            for asset in self._by_serial.get(serial, ()):
                snapshots.append(
                    MeterAssetVeeSnapshot(
                        meter_serial=asset.meter_serial,
                        effective_from_utc=asset.effective_from_utc,
                        effective_to_utc=asset.effective_to_utc,
                        iana_timezone=asset.iana_timezone,
                        multiplier=asset.multiplier,
                        register_digits=asset.register_digits,
                        is_solar_bidirectional=asset.is_solar_bidirectional,
                        service_point_code=asset.service_point_code,
                    )
                )
        return tuple(snapshots)

    async def get_current_topology_by_serials(
        self, meter_serials: Sequence[str]
    ) -> Mapping[str, MeterTopologySnapshot]:
        found: dict[str, MeterTopologySnapshot] = {}
        for serial in meter_serials:
            cleaned = serial.strip()
            asset = await self.get_current_by_serial(cleaned)
            if asset is not None:
                found[cleaned] = MeterTopologySnapshot(
                    meter_serial=asset.meter_serial,
                    service_point_code=asset.service_point_code,
                )
        return found

    async def get_by_connection_external(
        self, *, connection_id: str, external_entity_id: str
    ) -> MeterAsset | None:
        conn, ext = connection_id.strip(), external_entity_id.strip()
        for versions in self._by_serial.values():
            for asset in reversed(versions):
                if (
                    asset.is_current
                    and asset.source_connection_id == conn
                    and asset.external_entity_id == ext
                ):
                    return asset
        return None

    async def list_by_group(self, group_id: str) -> Sequence[MeterAsset]:
        clean = group_id.strip()
        return [
            asset
            for versions in self._by_serial.values()
            for asset in versions
            if asset.is_current and asset.group_id == clean
        ]

    async def list_primary_page(
        self, *, after_id: str | None = None, limit: int = 200
    ) -> Sequence[MeterAsset]:
        rows = [
            asset
            for versions in self._by_serial.values()
            for asset in versions
            if asset.is_current
            and asset.is_primary
            and (after_id is None or asset.id > after_id.strip())
        ]
        rows.sort(key=lambda a: a.id)
        return rows[: max(1, min(limit, 1000))]

    async def tombstone_by_group(
        self, *, group_id: str, updated_at_utc: datetime
    ) -> Result[int, DomainError]:
        clean = group_id.strip()
        count = 0
        for versions in self._by_serial.values():
            for idx, existing in enumerate(versions):
                if existing.is_current and existing.group_id == clean:
                    versions[idx] = replace(
                        existing, is_current=False, effective_to_utc=updated_at_utc
                    )
                    count += 1
        return Result.ok(count)

    async def reassign_group(
        self,
        *,
        from_group_id: str,
        to_group_id: str,
        updated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        _ = updated_at_utc
        src, dst = from_group_id.strip(), to_group_id.strip()
        count = 0
        for versions in self._by_serial.values():
            for idx, existing in enumerate(versions):
                if existing.is_current and existing.group_id == src:
                    versions[idx] = replace(existing, group_id=dst, is_primary=False)
                    count += 1
        return Result.ok(count)


def _merge_event_details(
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


class InMemoryMeterEventStore:
    """PostgreSQL-parity ``MeterEventRepositoryPort`` with two-phase ESCALATING lease fencing."""

    def __init__(self) -> None:
        self._by_external_id: dict[str, MeterEvent] = {}
        self._id_to_external_id: dict[str, str] = {}

    @property
    def total_records(self) -> int:
        return len(self._by_external_id)

    async def get_by_external_id(self, external_event_id: str) -> MeterEvent | None:
        cleaned = external_event_id.strip()
        return self._by_external_id.get(cleaned) if cleaned else None

    async def list_meter_events(
        self,
        *,
        query: str | None = None,
        event_category: MeterEventCategory | None = None,
        severity: MeterEventSeverity | None = None,
        status: MeterEventStatus | None = None,
        hes_vendor: str | None = None,
        feeder_id: str | None = None,
        transformer_id: str | None = None,
        meter_serial: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> OpsPage[MeterEvent]:
        _ = (
            query,
            event_category,
            severity,
            status,
            hes_vendor,
            feeder_id,
            transformer_id,
            meter_serial,
            from_utc,
            to_utc,
        )
        items = list(self._by_external_id.values())
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_open_event_meter_serials(
        self,
        meter_serials: Sequence[str],
        *,
        event_category: MeterEventCategory | None = None,
    ) -> frozenset[str]:
        targets = {s.strip() for s in meter_serials if s.strip()}
        if not targets:
            return frozenset()
        return frozenset(
            rec.meter_serial
            for rec in self._by_external_id.values()
            if rec.meter_serial in targets
            and (event_category is None or rec.event_category is event_category)
            and rec.status
            in (
                MeterEventStatus.OPEN,
                MeterEventStatus.ESCALATING,
                MeterEventStatus.ESCALATED,
            )
        )

    async def bulk_upsert(
        self, records: Sequence[MeterEvent]
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        if not records:
            return Result.ok(())
        for rec in records:
            err = rec.validate()
            if err is not None:
                return Result.fail(err)

        deduped: dict[str, MeterEvent] = {}
        for rec in records:
            rec_norm = MeterEvent(
                id=rec.id.strip(),
                external_event_id=rec.external_event_id.strip(),
                meter_serial=rec.meter_serial.strip(),
                hes_vendor=rec.hes_vendor.strip().lower(),
                event_category=rec.event_category,
                severity=rec.severity,
                status=rec.status,
                detected_at_utc=rec.detected_at_utc.astimezone(UTC),
                event_type_code=_strip_optional(rec.event_type_code),
                service_point_id=_strip_optional(rec.service_point_id),
                transformer_id=_strip_optional(rec.transformer_id),
                feeder_id=_strip_optional(rec.feeder_id),
                details_json=_merge_event_details(None, rec.details_json),
                escalation_group_workflow_id=_strip_optional(rec.escalation_group_workflow_id),
                escalation_lease_expires_at_utc=(
                    rec.escalation_lease_expires_at_utc.astimezone(UTC)
                    if rec.escalation_lease_expires_at_utc is not None
                    else None
                ),
                escalated_at_utc=(
                    rec.escalated_at_utc.astimezone(UTC)
                    if rec.escalated_at_utc is not None
                    else None
                ),
                resolved_at_utc=(
                    rec.resolved_at_utc.astimezone(UTC) if rec.resolved_at_utc is not None else None
                ),
            )
            prior = deduped.get(rec_norm.external_event_id)
            if prior is None:
                deduped[rec_norm.external_event_id] = rec_norm
                continue
            if (
                prior.event_category is not rec_norm.event_category
                or prior.meter_serial != rec_norm.meter_serial
                or prior.hes_vendor != rec_norm.hes_vendor
            ):
                return Result.fail(
                    ConflictError(
                        code="METER_EVENT_IDENTITY_CONFLICT",
                        message=(
                            f"Conflicting event identity for external_event_id "
                            f"'{rec_norm.external_event_id}'."
                        ),
                        remediation_hint=(
                            "Ensure external_event_id is unique per (event_category, meter_serial, hes_vendor)."
                        ),
                    )
                )
            if prior.status is MeterEventStatus.RESOLVED:
                continue
            if rec_norm.status is MeterEventStatus.RESOLVED:
                deduped[rec_norm.external_event_id] = rec_norm
                continue
            higher = (
                rec_norm.severity
                if _SEVERITY_RANK[rec_norm.severity] > _SEVERITY_RANK[prior.severity]
                else prior.severity
            )
            deduped[rec_norm.external_event_id] = replace(
                prior,
                severity=higher,
                detected_at_utc=min(prior.detected_at_utc, rec_norm.detected_at_utc),
                event_type_code=rec_norm.event_type_code or prior.event_type_code,
                service_point_id=rec_norm.service_point_id or prior.service_point_id,
                transformer_id=rec_norm.transformer_id or prior.transformer_id,
                feeder_id=rec_norm.feeder_id or prior.feeder_id,
                details_json=_merge_event_details(prior.details_json, rec_norm.details_json),
            )

        ordered = sorted(deduped.values(), key=lambda r: r.external_event_id)
        # Pre-check DB-level conflicts atomically before mutating store (matching savepoint rollback).
        staged_ids: dict[str, str] = {}
        for rec in ordered:
            existing = self._by_external_id.get(rec.external_event_id)
            if existing is not None:
                if (
                    existing.event_category is not rec.event_category
                    or existing.meter_serial != rec.meter_serial
                    or existing.hes_vendor != rec.hes_vendor
                ):
                    return Result.fail(
                        ConflictError(
                            code="METER_EVENT_IDENTITY_CONFLICT",
                            message=(
                                f"MeterEvent '{rec.external_event_id}' conflicted with an existing "
                                "event owned by a different event_category, meter_serial, or hes_vendor."
                            ),
                            remediation_hint=(
                                "Ensure external_event_id is unique per (event_category, meter_serial, hes_vendor)."
                            ),
                        )
                    )
            else:
                owner_ext = self._id_to_external_id.get(rec.id) or staged_ids.get(rec.id)
                if owner_ext is not None and owner_ext != rec.external_event_id:
                    return Result.fail(
                        ConflictError(
                            code="DUPLICATE_METER_EVENT_ID",
                            message=f"MeterEvent primary ID '{rec.id}' is already owned by '{owner_ext}'.",
                            remediation_hint="Ensure distinct external_event_id records carry unique primary IDs.",
                        )
                    )
                staged_ids[rec.id] = rec.external_event_id

        persisted: list[MeterEvent] = []
        for rec in ordered:
            existing = self._by_external_id.get(rec.external_event_id)
            if existing is None:
                self._by_external_id[rec.external_event_id] = rec
                self._id_to_external_id[rec.id] = rec.external_event_id
                persisted.append(rec)
                continue
            if existing.status is MeterEventStatus.RESOLVED:
                merged = existing
            else:
                higher_sev = (
                    rec.severity
                    if _SEVERITY_RANK[rec.severity] > _SEVERITY_RANK[existing.severity]
                    else existing.severity
                )
                merged = replace(
                    existing,
                    severity=higher_sev,
                    detected_at_utc=min(existing.detected_at_utc, rec.detected_at_utc),
                    event_type_code=rec.event_type_code or existing.event_type_code,
                    service_point_id=rec.service_point_id or existing.service_point_id,
                    transformer_id=rec.transformer_id or existing.transformer_id,
                    feeder_id=rec.feeder_id or existing.feeder_id,
                    details_json=_merge_event_details(existing.details_json, rec.details_json),
                )
            self._by_external_id[rec.external_event_id] = merged
            persisted.append(merged)
        return Result.ok(tuple(persisted))

    async def claim_overdue_open_events(
        self,
        *,
        older_than_utc: datetime,
        escalation_workflow_id: str,
        now_utc: datetime,
        lease_expires_at_utc: datetime,
        event_category: MeterEventCategory | None = None,
        limit: int = 500,
    ) -> Result[tuple[MeterEvent, ...], DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Pass the Temporal workflow ID owning the escalation lease.",
                )
            )
        cutoff_res = _require_aware_utc(older_than_utc, field_name="older_than_utc")
        if cutoff_res.is_err:
            return Result.fail(cutoff_res.unwrap_err())
        now_res = _require_aware_utc(now_utc, field_name="now_utc")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        lease_res = _require_aware_utc(lease_expires_at_utc, field_name="lease_expires_at_utc")
        if lease_res.is_err:
            return Result.fail(lease_res.unwrap_err())
        if isinstance(limit, bool) or not (1 <= limit <= 2_000):
            return Result.fail(
                ValidationError(
                    code="INVALID_LIMIT",
                    message=f"limit must be an integer between 1 and 2000, got {limit!r}.",
                    remediation_hint="Use a chunked claim limit in [1, 2000].",
                )
            )

        cutoff = cutoff_res.unwrap()
        now = now_res.unwrap()
        lease_exp = lease_res.unwrap()
        if lease_exp <= now:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_LEASE",
                    message="lease_expires_at_utc must be strictly greater than now_utc.",
                    remediation_hint="Set lease_expires_at_utc into the future relative to now_utc.",
                )
            )

        candidates = [
            rec
            for rec in self._by_external_id.values()
            if rec.detected_at_utc <= cutoff
            and (event_category is None or rec.event_category is event_category)
            and (
                rec.status is MeterEventStatus.OPEN
                or (
                    rec.status is MeterEventStatus.ESCALATING
                    and (
                        rec.escalation_lease_expires_at_utc is None
                        or rec.escalation_lease_expires_at_utc <= now
                    )
                )
            )
        ]
        candidates.sort(key=lambda r: (r.detected_at_utc, r.id))

        claimed: list[MeterEvent] = []
        for rec in candidates[:limit]:
            leased = replace(
                rec,
                status=MeterEventStatus.ESCALATING,
                escalation_group_workflow_id=clean_wf_id,
                escalation_lease_expires_at_utc=lease_exp,
            )
            self._by_external_id[rec.external_event_id] = leased
            claimed.append(leased)
        return Result.ok(tuple(claimed))

    async def confirm_escalated(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
        escalated_at_utc: datetime,
    ) -> Result[int, DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow ID confirming escalation.",
                )
            )
        esc_res = _require_aware_utc(escalated_at_utc, field_name="escalated_at_utc")
        if esc_res.is_err:
            return Result.fail(esc_res.unwrap_err())
        esc_at = esc_res.unwrap()
        id_set = {eid.strip() for eid in event_ids if eid and eid.strip()}
        updated = 0
        for ext_id, rec in list(self._by_external_id.items()):
            if (
                rec.id in id_set
                and rec.status is MeterEventStatus.ESCALATING
                and rec.escalation_group_workflow_id == clean_wf_id
            ):
                self._by_external_id[ext_id] = replace(
                    rec,
                    status=MeterEventStatus.ESCALATED,
                    escalation_lease_expires_at_utc=None,
                    escalated_at_utc=max(rec.detected_at_utc, esc_at),
                )
                updated += 1
        return Result.ok(updated)

    async def release_escalation_claim(
        self,
        *,
        event_ids: Sequence[str],
        escalation_workflow_id: str,
    ) -> Result[int, DomainError]:
        clean_wf_id = escalation_workflow_id.strip()
        if not clean_wf_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_ESCALATION_WORKFLOW_ID",
                    message="escalation_workflow_id must be non-empty.",
                    remediation_hint="Provide the Temporal workflow ID releasing the escalation claim.",
                )
            )
        id_set = {eid.strip() for eid in event_ids if eid and eid.strip()}
        released = 0
        for ext_id, rec in list(self._by_external_id.items()):
            if (
                rec.id in id_set
                and rec.status is MeterEventStatus.ESCALATING
                and rec.escalation_group_workflow_id == clean_wf_id
            ):
                self._by_external_id[ext_id] = replace(
                    rec,
                    status=MeterEventStatus.OPEN,
                    escalation_group_workflow_id=None,
                    escalation_lease_expires_at_utc=None,
                )
                released += 1
        return Result.ok(released)

    async def mark_resolved(
        self,
        *,
        external_event_id: str,
        resolved_at_utc: datetime,
    ) -> Result[MeterEvent, DomainError]:
        ext_id = external_event_id.strip()
        if not ext_id:
            return Result.fail(
                ValidationError(
                    code="INVALID_EXTERNAL_EVENT_ID",
                    message="external_event_id must be non-empty.",
                    remediation_hint="Provide a non-blank external_event_id to mark resolved.",
                )
            )
        resolved_res = _require_aware_utc(resolved_at_utc, field_name="resolved_at_utc")
        if resolved_res.is_err:
            return Result.fail(resolved_res.unwrap_err())
        resolved_ts = resolved_res.unwrap()

        existing = self._by_external_id.get(ext_id)
        if existing is None:
            return Result.fail(
                NotFoundError(
                    code="METER_EVENT_NOT_FOUND",
                    message=f"Meter event '{ext_id}' not found.",
                    remediation_hint="Ensure the meter event exists before marking it resolved.",
                )
            )
        if existing.status is MeterEventStatus.RESOLVED:
            return Result.ok(existing)
        if resolved_ts < existing.detected_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_RESOLVE_TIMESTAMP",
                    message="resolved_at_utc cannot precede meter event detected_at_utc.",
                    remediation_hint="Verify HES clock synchronization.",
                )
            )
        resolved = replace(
            existing,
            status=MeterEventStatus.RESOLVED,
            escalation_lease_expires_at_utc=None,
            escalation_group_workflow_id=(
                None if existing.escalated_at_utc is None else existing.escalation_group_workflow_id
            ),
            resolved_at_utc=resolved_ts,
        )
        self._by_external_id[ext_id] = resolved
        return Result.ok(resolved)


class InMemoryBatchManifestStore:
    """PostgreSQL-parity ``BatchManifestRepositoryPort`` enforcing zero-loss & state guards."""

    def __init__(self) -> None:
        self._by_id: dict[str, BatchManifest] = {}
        self._by_sha: dict[str, BatchManifest] = {}

    async def get_by_id(self, batch_id: str) -> BatchManifest | None:
        return self._by_id.get(batch_id)

    async def get_by_bronze_sha256(self, bronze_sha256: str) -> BatchManifest | None:
        return self._by_sha.get(bronze_sha256.strip().lower())

    async def list_batches(
        self,
        *,
        status: BatchStatus | str | None = None,
        hes_vendor: str | None = None,
        correlation_id: str | None = None,
        from_utc: datetime | None = None,
        to_utc: datetime | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        _ = (status, hes_vendor, correlation_id, from_utc, to_utc)
        items = list(self._by_id.values())
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def list_silver_batches(
        self,
        *,
        hes_vendor: str | None = None,
        batch_id: str | None = None,
        source_connection_id: str | None = None,
        limit: int = 500,
        offset: int = 0,
    ) -> OpsPage[BatchManifest]:
        _ = (hes_vendor, batch_id, source_connection_id)
        items = [b for b in self._by_id.values() if b.silver_uri is not None]
        return OpsPage(items=tuple(items[offset : offset + limit]), total_count=len(items))

    async def save(self, manifest: BatchManifest) -> Result[BatchManifest, DomainError]:
        if (
            manifest.raw_row_count < 0
            or manifest.valid_row_count < 0
            or manifest.quarantined_row_count < 0
            or manifest.duplicate_row_count < 0
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_BATCH_METRICS",
                    message=f"Refusing to persist negative row counts for batch '{manifest.id}'.",
                    remediation_hint="All batch reconciliation counts must be non-negative.",
                )
            )
        norm_sha = manifest.bronze_sha256.strip().lower()
        existing_by_id = self._by_id.get(manifest.id)
        if existing_by_id is not None:
            if existing_by_id.bronze_sha256.strip().lower() != norm_sha:
                return Result.fail(
                    ConflictError(
                        code="BATCH_ID_CONFLICT",
                        message=f"Batch '{manifest.id}' already exists with a different bronze_sha256.",
                        remediation_hint="Use a unique batch_id per Bronze file.",
                    )
                )
            if manifest.status not in _ALLOWED_BATCH_TRANSITIONS[existing_by_id.status]:
                return Result.fail(
                    ConflictError(
                        code="ILLEGAL_BATCH_TRANSITION",
                        message=(
                            f"Illegal BatchManifest transition {existing_by_id.status.value} "
                            f"-> {manifest.status.value} for '{manifest.id}'."
                        ),
                        remediation_hint="Respect the monotonic BatchManifest lifecycle.",
                    )
                )
        existing_by_sha = self._by_sha.get(norm_sha)
        if existing_by_sha is not None and existing_by_sha.id != manifest.id:
            return Result.fail(
                ConflictError(
                    code="DUPLICATE_BRONZE_FILE",
                    message=f"Bronze SHA-256 '{norm_sha}' is already claimed by batch '{existing_by_sha.id}'.",
                    remediation_hint="Reuse the existing batch manifest for idempotent replay.",
                )
            )
        if (
            manifest.status in (BatchStatus.NORMALIZED, BatchStatus.DELIVERED)
            and not manifest.is_zero_loss_balanced
        ):
            return Result.fail(
                ValidationError(
                    code="ZERO_LOSS_RECONCILIATION_MISMATCH",
                    message=(
                        f"Batch '{manifest.id}' violates raw == valid + quarantined + duplicate: "
                        f"{manifest.raw_row_count} != {manifest.valid_row_count} + "
                        f"{manifest.quarantined_row_count} + {manifest.duplicate_row_count}."
                    ),
                    remediation_hint="Reconcile all parsed Bronze rows before saving NORMALIZED/DELIVERED.",
                )
            )
        stored = (
            replace(existing_by_id, status=BatchStatus.DELIVERED)
            if existing_by_id is not None
            and existing_by_id.status is BatchStatus.NORMALIZED
            and manifest.status is BatchStatus.DELIVERED
            else manifest
        )
        self._by_id[manifest.id] = stored
        self._by_sha[norm_sha] = stored
        return Result.ok(stored)


class InMemoryDeliveryLedgerStore:
    """PostgreSQL-parity ``DeliveryLedgerRepositoryPort`` with lease expiry & attempt fencing."""

    def __init__(
        self,
        *,
        retain_request_payload_json: bool = True,
        clock_override: Callable[[], datetime] | None = None,
    ) -> None:
        self._by_key: dict[str, DeliveryLedgerEntry] = {}
        self._retain_request_payload_json = retain_request_payload_json
        self._clock_override = clock_override

    @property
    def entries(self) -> tuple[DeliveryLedgerEntry, ...]:
        return tuple(self._by_key.values())

    def _strip_if_compact(self, entry: DeliveryLedgerEntry) -> DeliveryLedgerEntry:
        if self._retain_request_payload_json:
            return entry
        compact_req: JsonDict | None = (
            dict(_COMPACT_PAYLOAD_SENTINEL) if entry.outbound_payload_uri is None else None
        )
        return replace(entry, request_payload_json=compact_req, response_payload_json=None)

    async def get_by_id(self, delivery_id: str) -> DeliveryLedgerEntry | None:
        return next((entry for entry in self._by_key.values() if entry.id == delivery_id), None)

    async def get_by_idempotency_key(self, idempotency_key: str) -> DeliveryLedgerEntry | None:
        return self._by_key.get(idempotency_key)

    async def list_by_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        limit: int = 500,
    ) -> Sequence[DeliveryLedgerEntry]:
        clean_type = str(entity_type).strip().upper()
        matched = [
            entry
            for entry in self._by_key.values()
            if entry.entity_type == clean_type and entry.entity_id == entity_id
        ]
        return matched[:limit]

    async def claim_in_flight(
        self,
        entry: DeliveryLedgerEntry,
        *,
        now_utc: datetime | None = None,
    ) -> Result[DeliveryClaimResult, DomainError]:
        if entry.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ValidationError(
                    code="INVALID_CLAIM_STATE",
                    message="Phase 1 claim_in_flight requires DeliveryStatus.IN_FLIGHT.",
                    remediation_hint="Construct entry via DeliveryLedgerEntry.in_flight(...).",
                )
            )
        raw_now = (
            self._clock_override()
            if self._clock_override is not None
            else (now_utc if now_utc is not None else entry.created_at_utc)
        )
        now_res = _require_aware_utc(raw_now, field_name="now_utc")
        if now_res.is_err:
            return Result.fail(now_res.unwrap_err())
        current_utc = now_res.unwrap()

        existing = self._by_key.get(entry.idempotency_key)
        if existing is None:
            stored = self._strip_if_compact(entry)
            self._by_key[entry.idempotency_key] = stored
            return Result.ok(
                DeliveryClaimResult(entry=stored, outcome=DeliveryClaimOutcome.CLAIMED_NEW)
            )

        if (
            existing.payload_sha256 != entry.payload_sha256
            or existing.target_system != entry.target_system
        ):
            return Result.fail(
                IdempotencyPayloadMismatchError(
                    code="IDEMPOTENCY_KEY_PAYLOAD_MISMATCH",
                    message=(
                        f"Idempotency key '{entry.idempotency_key}' was previously used for "
                        f"target='{existing.target_system}', sha256='{existing.payload_sha256}'."
                    ),
                    remediation_hint="Use a distinct idempotency_key for modified payloads or targets.",
                )
            )

        if existing.status is DeliveryStatus.DELIVERED:
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_DELIVERED)
            )

        if existing.status is DeliveryStatus.IN_FLIGHT:
            if existing.is_lease_expired(now_utc=current_utc):
                return Result.ok(
                    DeliveryClaimResult(
                        entry=existing,
                        outcome=DeliveryClaimOutcome.STALE_IN_FLIGHT_REQUIRES_RECONCILIATION,
                    )
                )
            return Result.ok(
                DeliveryClaimResult(entry=existing, outcome=DeliveryClaimOutcome.ALREADY_IN_FLIGHT)
            )

        lease_secs = 300
        if entry.lease_expires_at_utc is not None:
            computed = int((entry.lease_expires_at_utc - entry.created_at_utc).total_seconds())
            if computed > 0:
                lease_secs = computed
        reclaim_res = existing.reclaim_in_flight(
            claimed_at_utc=current_utc,
            lease_seconds=lease_secs,
            request_payload_json=entry.request_payload_json,
            outbound_payload_uri=entry.outbound_payload_uri,
        )
        if reclaim_res.is_err:
            return Result.fail(reclaim_res.unwrap_err())
        reclaimed = self._strip_if_compact(reclaim_res.unwrap())
        self._by_key[entry.idempotency_key] = reclaimed
        return Result.ok(
            DeliveryClaimResult(
                entry=reclaimed,
                outcome=DeliveryClaimOutcome.RECLAIMED_AFTER_FAILURE,
            )
        )

    async def update_final(
        self, entry: DeliveryLedgerEntry
    ) -> Result[DeliveryLedgerEntry, DomainError]:
        if entry.status is DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ValidationError(
                    code="INVALID_DELIVERY_TRANSITION",
                    message="update_final() cannot transition a delivery ledger row back to IN_FLIGHT.",
                    remediation_hint="Use claim_in_flight() to reclaim FAILED/RETRYING rows.",
                )
            )
        existing = self._by_key.get(entry.idempotency_key)
        if existing is None or existing.id != entry.id:
            return Result.fail(
                NotFoundError(
                    code="DELIVERY_NOT_FOUND",
                    message=f"Delivery '{entry.id}' does not exist.",
                    remediation_hint="Claim the delivery in Phase 1 before updating its final state.",
                )
            )
        if existing.status is DeliveryStatus.DELIVERED:
            return Result.fail(
                ConflictError(
                    code="DELIVERY_ALREADY_FINALIZED",
                    message=f"Delivery '{entry.idempotency_key}' is already DELIVERED and immutable.",
                    remediation_hint="Never overwrite an already DELIVERED ledger entry.",
                )
            )
        if existing.status is not DeliveryStatus.IN_FLIGHT:
            return Result.fail(
                ConflictError(
                    code="INVALID_DELIVERY_TRANSITION",
                    message=(
                        f"Cannot finalize delivery '{entry.idempotency_key}' from status "
                        f"'{existing.status.value}'."
                    ),
                    remediation_hint="Reclaim the delivery into IN_FLIGHT before finalizing.",
                )
            )
        if entry.attempt_count != existing.attempt_count:
            return Result.fail(
                ConflictError(
                    code="STALE_DELIVERY_ATTEMPT",
                    message=(
                        f"Stale worker attempted to finalize attempt {entry.attempt_count}; "
                        f"current ledger attempt is {existing.attempt_count}."
                    ),
                    remediation_hint="Abort stale worker update; a newer attempt owns the lease.",
                )
            )
        merged = replace(
            entry,
            outbound_payload_uri=entry.outbound_payload_uri or existing.outbound_payload_uri,
        )
        stored = self._strip_if_compact(merged)
        self._by_key[entry.idempotency_key] = stored
        return Result.ok(stored)

    async def record_delivered_batch(
        self, entries: Sequence[DeliveryLedgerEntry]
    ) -> Result[Mapping[str, str], DomainError]:
        ids: dict[str, str] = {}
        for entry in entries:
            stored = self._strip_if_compact(entry)
            self._by_key[entry.idempotency_key] = stored
            ids[entry.idempotency_key] = stored.id
        return Result.ok(ids)

    async def attach_cold_bundle_refs_batch(
        self, attachments: Sequence[object]
    ) -> Result[int, DomainError]:
        _ = attachments
        return Result.ok(0)


InMemoryGlobalEntityMapStore = InMemoryGlobalEntityMapRepository
