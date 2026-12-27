"""Dynamic meter/billing seeding and outage transition helpers for CausalityEngine."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime

from gridtwin.domain.assets import (
    BillingAccountState,
    MeterBreakerState,
    MeterDynamicState,
    OutageAssetType,
    OutageIncidentRecord,
    PremiseClass,
)
from gridtwin.domain.topology import FeederBreakerState, TransformerStatus
from gridtwin.world.asset_registry import UtilityAssetRegistry
from gridtwin.world.topology_store import Scd2TopologyStore
from seedwork import DomainError, Result


def _deterministic_variance(seed: int, meter_serial: str) -> float:
    digest = hashlib.sha256(f"{seed}:var:{meter_serial}".encode()).digest()
    unit = int.from_bytes(digest[:4], "big") / float(1 << 32)
    return 0.75 + 0.50 * unit


def build_initial_dynamic_state(
    registry: UtilityAssetRegistry,
    topology: Scd2TopologyStore,
) -> tuple[dict[str, MeterDynamicState], dict[str, BillingAccountState]]:
    """Seed topology store, dynamic meter states, and billing accounts from UtilityAssetRegistry."""
    sp_recs = registry.slice_entity("ServicePoints", page_size=100_000).unwrap().records
    prem_recs = registry.slice_entity("Premises", page_size=100_000).unwrap().records
    bind_recs = registry.slice_entity("MeterHesBindings", page_size=100_000).unwrap().records
    topo_recs = registry.slice_entity("GridTopology", page_size=100_000).unwrap().records
    meter_recs = registry.slice_entity("MeterAssets", page_size=100_000).unwrap().records

    sp_acct = {str(r["service_point_code"]): str(r.get("account_number") or "") for r in sp_recs}
    sp_prem = {str(r["service_point_code"]): str(r.get("premise_code") or "") for r in sp_recs}
    prem_cls = {
        str(r["premise_code"]): str(r.get("premise_type") or "RESIDENTIAL") for r in prem_recs
    }
    vendor_map = {
        str(r["meter_serial"]): str(r.get("hes_vendor") or "landis_gyr") for r in bind_recs
    }

    topology.seed_from_records(topo_recs, base_time_utc=registry.base_time_utc)

    meters: dict[str, MeterDynamicState] = {}
    billing: dict[str, BillingAccountState] = {}
    for idx, rec in enumerate(meter_recs):
        serial = str(rec["meter_serial"])
        sp_code = str(rec.get("service_point_code") or "")
        acct = sp_acct.get(sp_code, "")
        raw_cls = prem_cls.get(sp_prem.get(sp_code, ""), "RESIDENTIAL").upper()
        premise_class = (
            PremiseClass.COMMERCIAL
            if raw_cls == "COMMERCIAL"
            else PremiseClass.INDUSTRIAL
            if raw_cls == "INDUSTRIAL"
            else PremiseClass.RESIDENTIAL
        )
        raw_mult = rec.get("multiplier")
        multiplier = (
            float(raw_mult)
            if isinstance(raw_mult, (int, float)) and not isinstance(raw_mult, bool)
            else 1.0
        )
        meters[serial] = MeterDynamicState(
            meter_serial=serial,
            service_point_code=sp_code,
            account_number=acct,
            hes_vendor=vendor_map.get(serial, "landis_gyr"),
            premise_class=premise_class,
            iana_timezone=str(rec.get("iana_timezone") or "America/Chicago"),
            ct_pt_multiplier=multiplier,
            is_solar_bidirectional=bool(rec.get("is_solar_bidirectional", False)),
            has_ev_charger=(idx % 7 == 0 and premise_class is PremiseClass.RESIDENTIAL),
            medical_baseline=(idx % 20 == 0),
            variance_factor=_deterministic_variance(registry.seed, serial),
        )
        if acct and acct not in billing:
            billing[acct] = BillingAccountState(
                account_number=acct,
                arrears_usd=round(float((idx % 6) * 45.0), 2),
                is_paid_in_full=(idx % 6 == 0),
                is_life_support=(idx % 20 == 0),
            )
    return meters, billing


def open_fault_outage_transition(
    *,
    meters: dict[str, MeterDynamicState],
    outages: list[OutageIncidentRecord],
    outage_seq: int,
    asset_type: OutageAssetType,
    asset_id: str,
    sp_codes: Sequence[str],
    root_cause_code: str,
    is_major_event: bool,
    ts: datetime,
) -> OutageIncidentRecord:
    """De-energize downstream CLOSED meters and append a new OutageIncidentRecord."""
    sp_set = set(sp_codes)
    affected = tuple(serial for serial, m in meters.items() if m.service_point_code in sp_set)
    for serial in affected:
        meter = meters[serial]
        if meter.breaker_state is MeterBreakerState.CLOSED:
            meters[serial] = replace(meter, breaker_state=MeterBreakerState.DE_ENERGIZED_FAULT)
    incident = OutageIncidentRecord(
        outage_id=f"gtn-out-{outage_seq:06d}",
        asset_type=asset_type,
        asset_id=asset_id,
        affected_meter_serials=affected,
        started_at_utc=ts,
        root_cause_code=root_cause_code,
        is_major_event=is_major_event,
    )
    outages.append(incident)
    return incident


def close_fault_outage_transition(
    *,
    meters: dict[str, MeterDynamicState],
    topology: Scd2TopologyStore,
    outages: list[OutageIncidentRecord],
    asset_type: OutageAssetType,
    asset_id: str,
    sp_codes: Sequence[str],
    ts: datetime,
) -> OutageIncidentRecord | None:
    """Re-energize faulted downstream meters when upstream is healthy and close matching outage."""
    sp_set = set(sp_codes)
    for serial, meter in list(meters.items()):
        if meter.service_point_code not in sp_set:
            continue
        fdr_ok, tx_ok = topology.is_service_point_energized(meter.service_point_code)
        if fdr_ok and tx_ok and meter.breaker_state is MeterBreakerState.DE_ENERGIZED_FAULT:
            meters[serial] = replace(meter, breaker_state=MeterBreakerState.CLOSED)
    for idx in range(len(outages) - 1, -1, -1):
        inc = outages[idx]
        if (
            inc.asset_type == asset_type
            and inc.asset_id == asset_id
            and inc.restored_at_utc is None
        ):
            closed = replace(inc, restored_at_utc=max(ts, inc.started_at_utc))
            outages[idx] = closed
            return closed
    return None


def trip_topology_asset(
    *,
    meters: dict[str, MeterDynamicState],
    topology: Scd2TopologyStore,
    outages: list[OutageIncidentRecord],
    outage_seq: int,
    asset_type: OutageAssetType,
    asset_id: str,
    root_cause_code: str,
    is_major_event: bool,
    ts: datetime,
) -> Result[OutageIncidentRecord, DomainError]:
    """Trip a transformer or feeder in topology and de-energize all downstream meters."""
    if asset_type is OutageAssetType.TRANSFORMER:
        tx_res = topology.set_transformer_status(asset_id, TransformerStatus.TRIPPED)
        if tx_res.is_err:
            return Result.fail(tx_res.unwrap_err())
        sp_codes = topology.service_points_under_transformer(asset_id)
    else:
        fdr_res = topology.set_feeder_breaker(asset_id, FeederBreakerState.TRIPPED)
        if fdr_res.is_err:
            return Result.fail(fdr_res.unwrap_err())
        sp_codes = topology.service_points_under_feeder(asset_id)
    return Result.ok(
        open_fault_outage_transition(
            meters=meters,
            outages=outages,
            outage_seq=outage_seq,
            asset_type=asset_type,
            asset_id=asset_id,
            sp_codes=sp_codes,
            root_cause_code=root_cause_code,
            is_major_event=is_major_event,
            ts=ts,
        )
    )


def restore_topology_asset(
    *,
    meters: dict[str, MeterDynamicState],
    topology: Scd2TopologyStore,
    outages: list[OutageIncidentRecord],
    asset_type: OutageAssetType,
    asset_id: str,
    ts: datetime,
) -> Result[OutageIncidentRecord | None, DomainError]:
    """Restore a tripped transformer or feeder and close its active outage record."""
    if asset_type is OutageAssetType.TRANSFORMER:
        tx_res = topology.set_transformer_status(asset_id, TransformerStatus.HEALTHY)
        if tx_res.is_err:
            return Result.fail(tx_res.unwrap_err())
        sp_codes = topology.service_points_under_transformer(asset_id)
    else:
        fdr_res = topology.set_feeder_breaker(asset_id, FeederBreakerState.CLOSED)
        if fdr_res.is_err:
            return Result.fail(fdr_res.unwrap_err())
        sp_codes = topology.service_points_under_feeder(asset_id)
    return Result.ok(
        close_fault_outage_transition(
            meters=meters,
            topology=topology,
            outages=outages,
            asset_type=asset_type,
            asset_id=asset_id,
            sp_codes=sp_codes,
            ts=ts,
        )
    )


__all__ = [
    "build_initial_dynamic_state",
    "close_fault_outage_transition",
    "open_fault_outage_transition",
    "restore_topology_asset",
    "trip_topology_asset",
]
