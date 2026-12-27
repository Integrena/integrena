"""Thread-safe UtilityAssetRegistry managing seeded and mutated virtual utility state."""

from __future__ import annotations

import threading
from collections import OrderedDict, deque
from collections.abc import Callable, Sequence
from datetime import UTC, datetime

from gridtwin.domain.entities import (
    DEFAULT_BASE_TIME_UTC,
    ENTITY_PRIMARY_KEYS,
    ENTITY_SCHEMAS,
    MAX_DYNAMIC_ORDERS_PER_ENTITY,
    MUTATION_HISTORY_LIMIT,
    UPSERT_ENTITIES,
    EntityPageSlice,
    FleetScale,
    MutationEvent,
    canonicalize_entity_name,
    decode_cursor,
    encode_cursor,
)
from gridtwin.domain.malformed_records import build_malformed_record
from gridtwin.world.seed_factory import build_seeded_utility_world
from seedwork import DomainError, JsonDict, Result, ValidationError


class UtilityAssetRegistry:
    """Single deterministic, thread-safe source of truth for simulated utility entities."""

    def __init__(
        self,
        *,
        scale: FleetScale = FleetScale.STANDARD,
        seed: int = 42,
        base_time_utc: datetime = DEFAULT_BASE_TIME_UTC,
        max_dynamic_orders: int = MAX_DYNAMIC_ORDERS_PER_ENTITY,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if isinstance(seed, bool):
            raise ValueError("seed must be an int, not bool")
        if base_time_utc.tzinfo is None or base_time_utc.utcoffset() is None:
            raise ValueError("base_time_utc must be timezone-aware UTC")
        if isinstance(max_dynamic_orders, bool) or max_dynamic_orders < 1:
            raise ValueError("max_dynamic_orders must be >= 1")
        self._scale = scale
        self._seed = seed
        self._base_time_utc = base_time_utc.astimezone(UTC)
        self._max_dynamic_orders = max_dynamic_orders
        self._clock: Callable[[], datetime] = clock or (lambda: datetime.now(UTC))
        self._lock = threading.RLock()
        self._entities: dict[str, list[JsonDict]] = {}
        self._dynamic_orders: dict[str, OrderedDict[str, JsonDict]] = {}
        self._entity_pk_index: dict[str, dict[str, int]] = {}
        self._meters_by_sp: dict[str, list[str]] = {}
        self._topology_by_meter: dict[str, JsonDict] = {}
        self._meters_by_vendor: dict[str, list[JsonDict]] = {}
        self._mutations: deque[MutationEvent] = deque(maxlen=MUTATION_HISTORY_LIMIT)
        self._mutation_seq = 0
        self._build_world()

    @property
    def scale(self) -> FleetScale:
        return self._scale

    @property
    def seed(self) -> int:
        return self._seed

    @property
    def base_time_utc(self) -> datetime:
        return self._base_time_utc

    @property
    def mutation_count(self) -> int:
        with self._lock:
            return self._mutation_seq

    @property
    def recent_mutations(self) -> tuple[MutationEvent, ...]:
        with self._lock:
            return tuple(self._mutations)

    def _build_world(self) -> None:
        seeded = build_seeded_utility_world(
            scale=self._scale,
            seed=self._seed,
            base_time_utc=self._base_time_utc,
        )
        self._entities = seeded.entities
        self._dynamic_orders = {
            "ServiceOrders": OrderedDict(),
            "WorkOrders": OrderedDict(),
        }
        self._entity_pk_index = seeded.entity_pk_index
        self._meters_by_sp = seeded.meters_by_sp
        self._topology_by_meter = seeded.topology_by_meter
        self._meters_by_vendor = seeded.meters_by_vendor
        self._mutations.clear()
        self._mutation_seq = 0

    def reset(self) -> None:
        """Deterministically rebuild the utility asset world and clear mutations."""
        with self._lock:
            self._build_world()

    def discover_entity_schemas(
        self,
        entity_names: Sequence[str] | None = None,
    ) -> tuple[JsonDict, ...]:
        """Return canonical discovery schema descriptors for the requested entities."""
        if entity_names is None:
            return tuple(ENTITY_SCHEMAS.values())
        schemas: list[JsonDict] = []
        for raw_name in entity_names:
            canonical = canonicalize_entity_name(raw_name)
            if canonical is not None and canonical in ENTITY_SCHEMAS:
                schemas.append(ENTITY_SCHEMAS[canonical])
        return tuple(schemas)

    def meters_for_vendor(self, hes_vendor: str) -> tuple[JsonDict, ...]:
        """Return all MeterAsset dictionaries routed through a specific HES vendor."""
        with self._lock:
            return tuple(dict(rec) for rec in self._meters_by_vendor.get(hes_vendor, ()))

    def meter_serials_for_vendor(self, hes_vendor: str) -> tuple[str, ...]:
        """Return all meter serials belonging to one HES vendor."""
        with self._lock:
            return tuple(
                str(rec["meter_serial"]) for rec in self._meters_by_vendor.get(hes_vendor, ())
            )

    def all_meter_serials(self) -> tuple[str, ...]:
        """Return all seeded meter serials across every HES vendor."""
        with self._lock:
            return tuple(str(rec["meter_serial"]) for rec in self._entities["MeterAssets"])

    def topology_for_meter(self, meter_serial: str) -> JsonDict | None:
        """Look up the distribution feeder/transformer/service point for a meter serial."""
        with self._lock:
            rec = self._topology_by_meter.get(meter_serial)
            return dict(rec) if rec is not None else None

    def slice_entity(
        self,
        entity_name: str,
        *,
        cursor: str | None = None,
        page_size: int = 25,
        hes_vendor: str | None = None,
        inject_dirty: bool = False,
    ) -> Result[EntityPageSlice, DomainError]:
        """Return an opaque-cursor paginated slice of records for a canonical entity."""
        if isinstance(page_size, bool) or page_size < 1:
            return Result.fail(
                ValidationError(
                    code="INVALID_PAGE_SIZE",
                    message=f"page_size must be >= 1, got {page_size!r}.",
                    remediation_hint="Provide a positive integer page_size.",
                )
            )
        canonical = canonicalize_entity_name(entity_name)
        if canonical is None:
            return Result.fail(
                ValidationError(
                    code="UNKNOWN_ENTITY",
                    message=f"Unknown utility entity '{entity_name}'.",
                    remediation_hint="Query GET /discovery/entities to inspect supported entity names.",
                )
            )
        offset_res = decode_cursor(cursor) if cursor is not None else Result.ok(0)
        if offset_res.is_err:
            return Result.fail(offset_res.unwrap_err())
        offset = offset_res.unwrap()

        with self._lock:
            source = self._entities[canonical]
            if canonical in self._dynamic_orders:
                filtered = [*source, *self._dynamic_orders[canonical].values()]
            elif hes_vendor is not None and canonical == "MeterHesBindings":
                filtered = [rec for rec in source if rec.get("hes_vendor") == hes_vendor]
            elif hes_vendor is not None and canonical == "MeterAssets":
                filtered = list(self._meters_by_vendor.get(hes_vendor, ()))
            else:
                filtered = source

            page_records = [dict(rec) for rec in filtered[offset : offset + page_size]]
            next_offset = offset + len(page_records)
            has_more = next_offset < len(filtered)
            if inject_dirty and page_records:
                page_records.append(build_malformed_record(canonical, next_offset))

        return Result.ok(
            EntityPageSlice(
                entity_name=canonical,
                records=tuple(page_records),
                previous_cursor=cursor,
                next_cursor=encode_cursor(next_offset),
                has_more=has_more,
            )
        )

    def _sync_meter_indexes(
        self,
        *,
        pk_val: str,
        cloned: JsonDict,
        old_rec: JsonDict | None,
    ) -> None:
        old_sp = str(old_rec.get("service_point_code") or "") if old_rec is not None else ""
        new_sp = str(cloned.get("service_point_code") or "")
        if old_sp != new_sp:
            if old_sp and old_sp in self._meters_by_sp:
                self._meters_by_sp[old_sp] = [s for s in self._meters_by_sp[old_sp] if s != pk_val]
            if new_sp:
                self._meters_by_sp.setdefault(new_sp, []).append(pk_val)
                topo_idx = self._entity_pk_index["GridTopology"].get(new_sp)
                if topo_idx is not None:
                    self._topology_by_meter[pk_val] = self._entities["GridTopology"][topo_idx]
        if old_rec is not None:
            for vendor_meters in self._meters_by_vendor.values():
                for idx, existing in enumerate(vendor_meters):
                    if str(existing.get("meter_serial")) == pk_val:
                        vendor_meters[idx] = cloned
                        return
        mfr = str(cloned.get("manufacturer") or "").lower()
        vendor = (
            "itron"
            if "itron" in mfr
            else "siemens"
            if "siemens" in mfr
            else "zonos"
            if "zonos" in mfr
            else "landis_gyr"
        )
        self._meters_by_vendor[vendor].append(cloned)

    def record_mutation(
        self,
        entity_name: str,
        record: JsonDict,
        *,
        recorded_at_utc: datetime | None = None,
    ) -> Result[MutationEvent, DomainError]:
        """Append a newly mutated entity record cleanly to both entity state and bounded history."""
        canonical = canonicalize_entity_name(entity_name)
        if canonical is None:
            return Result.fail(
                ValidationError(
                    code="UNKNOWN_ENTITY",
                    message=f"Cannot record mutation for unknown entity '{entity_name}'.",
                    remediation_hint="Use a canonical utility entity name.",
                )
            )
        ts = (recorded_at_utc or self._clock()).astimezone(UTC)
        pk_field = ENTITY_PRIMARY_KEYS[canonical]
        with self._lock:
            self._mutation_seq += 1
            cloned = dict(record)
            pk_val = str(cloned.get(pk_field) or "")
            entity_list = self._entities[canonical]
            pk_index = self._entity_pk_index[canonical]

            if canonical in self._dynamic_orders:
                dyn = self._dynamic_orders[canonical]
                dyn_key = pk_val or f"__seq_{self._mutation_seq}"
                dyn[dyn_key] = cloned
                dyn.move_to_end(dyn_key)
                while len(dyn) > self._max_dynamic_orders:
                    dyn.popitem(last=False)
            elif canonical in UPSERT_ENTITIES and pk_val and pk_val in pk_index:
                old_rec = entity_list[pk_index[pk_val]]
                entity_list[pk_index[pk_val]] = cloned
                if canonical == "GridTopology":
                    for meter_serial in self._meters_by_sp.get(pk_val, ()):
                        self._topology_by_meter[meter_serial] = cloned
                elif canonical == "MeterAssets":
                    self._sync_meter_indexes(pk_val=pk_val, cloned=cloned, old_rec=old_rec)
            else:
                if pk_val:
                    pk_index[pk_val] = len(entity_list)
                entity_list.append(cloned)
                if canonical == "GridTopology" and pk_val:
                    for meter_serial in self._meters_by_sp.get(pk_val, ()):
                        self._topology_by_meter[meter_serial] = cloned
                elif canonical == "MeterAssets" and pk_val:
                    self._sync_meter_indexes(pk_val=pk_val, cloned=cloned, old_rec=None)

            event = MutationEvent(
                seq=self._mutation_seq,
                entity_name=canonical,
                record=cloned,
                recorded_at_utc=ts,
            )
            self._mutations.append(event)
            return Result.ok(event)

    def update_meter_lifecycle(
        self,
        meter_serial: str,
        *,
        lifecycle_status: str,
        recorded_at_utc: datetime | None = None,
    ) -> bool:
        """Update an existing MeterAsset record's lifecycle_status cleanly in-place."""
        ts = (recorded_at_utc or self._clock()).astimezone(UTC)
        with self._lock:
            idx = self._entity_pk_index["MeterAssets"].get(meter_serial)
            if idx is None:
                return False
            updated = dict(self._entities["MeterAssets"][idx])
            updated["lifecycle_status"] = lifecycle_status
            updated["updated_at_utc"] = ts.isoformat()
        mut_res = self.record_mutation("MeterAssets", updated, recorded_at_utc=ts)
        return mut_res.is_ok

    def seed_alignment_records(self, *, count: int = 4) -> dict[str, tuple[JsonDict, ...]]:
        """Expose the first N deterministic records per entity for local cell seed parity."""
        limit = max(1, count)
        with self._lock:
            return {
                name: tuple(dict(rec) for rec in records[:limit])
                for name, records in self._entities.items()
            }


__all__ = ["UtilityAssetRegistry"]
