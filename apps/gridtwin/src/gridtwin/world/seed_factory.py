"""Deterministic multi-scale seed builder for GridTwin UtilityAssetRegistry."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from gridtwin.domain.entities import (
    ENTITY_PRIMARY_KEYS,
    HES_VENDORS_ROTATION,
    VENDOR_META,
    FleetScale,
)
from seedwork import JsonDict


@dataclass(frozen=True)
class SeededUtilityWorld:
    """Immutable seed bundle used to initialize or reset UtilityAssetRegistry."""

    entities: dict[str, list[JsonDict]]
    entity_pk_index: dict[str, dict[str, int]]
    meters_by_sp: dict[str, list[str]]
    topology_by_meter: dict[str, JsonDict]
    meters_by_vendor: dict[str, list[JsonDict]]


def build_seeded_utility_world(
    *,
    scale: FleetScale,
    seed: int,
    base_time_utc: datetime,
) -> SeededUtilityWorld:
    """Build a referentially consistent utility asset graph for the given scale and seed."""
    meter_count = scale.meter_count
    substation_count = max(2, min(10, meter_count // 20))
    feeder_count = max(4, min(40, meter_count // 5))
    base_iso = base_time_utc.isoformat()

    consumers: list[JsonDict] = []
    premises: list[JsonDict] = []
    service_points: list[JsonDict] = []
    grid_topology: list[JsonDict] = []
    meter_assets: list[JsonDict] = []
    meter_hes_bindings: list[JsonDict] = []
    service_orders: list[JsonDict] = []
    work_orders: list[JsonDict] = []
    topology_by_meter: dict[str, JsonDict] = {}
    meters_by_vendor: dict[str, list[JsonDict]] = {vendor: [] for vendor in HES_VENDORS_ROTATION}

    order_types = ("REMOTE_CONNECT", "REMOTE_DISCONNECT", "METER_SWAP")
    work_types = ("METER_INSPECTION", "METER_REPLACEMENT", "TAMPER_INVESTIGATION")
    phases = ("A", "B", "C", "ABC")

    for idx in range(meter_count):
        seq = idx + 1
        vendor = HES_VENDORS_ROTATION[idx % len(HES_VENDORS_ROTATION)]
        mfr, model_code, prefix, endpoint_key, protocol = VENDOR_META[vendor]

        acct_num = f"ACCT-{seed:02d}{seq:05d}"
        prem_code = f"PREM-{seq:05d}"
        sp_code = f"SP-{seq:05d}"
        meter_serial = f"{prefix}-{seed:02d}{seq:05d}"

        sub_idx = (idx % substation_count) + 1
        fdr_idx = (idx % feeder_count) + 1
        tx_idx = (idx % 5) + 1
        substation_id = f"SUB-NORTH-{sub_idx:02d}"
        feeder_id = f"FDR-NORTH-{fdr_idx:02d}"
        transformer_id = f"TX-{fdr_idx:02d}{tx_idx:02d}"

        is_commercial = idx % 5 == 0
        is_solar = idx % 10 == 0
        iana_tz = "America/Chicago" if idx % 2 == 0 else "America/New_York"

        consumers.append(
            {
                "account_number": acct_num,
                "full_name": (
                    f"Commercial Facility {seq:04d} LLC"
                    if is_commercial
                    else f"Utility Customer {seq:04d}"
                ),
                "consumer_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
                "email": f"customer-{seq:05d}@example-utility.test",
                "phone": f"+1-512-555-{seq % 10000:04d}",
                "billing_cycle": f"CYCLE-{(idx % 4) + 1:02d}",
                "lifecycle_status": "ACTIVE",
            }
        )
        premises.append(
            {
                "premise_code": prem_code,
                "street_address": f"{100 + seq} Gridline Ave",
                "city": "Austin",
                "state_region": "TX",
                "postal_code": f"787{(idx % 90) + 10:02d}",
                "premise_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
            }
        )
        service_points.append(
            {
                "service_point_code": sp_code,
                "premise_code": prem_code,
                "account_number": acct_num,
                "commodity_type": "ELECTRIC",
                "voltage_level": "480V" if is_commercial else "240V",
                "lifecycle_status": "ENERGIZED",
            }
        )
        topo_rec: JsonDict = {
            "service_point_code": sp_code,
            "substation_id": substation_id,
            "feeder_id": feeder_id,
            "transformer_id": transformer_id,
            "phase_configuration": phases[idx % len(phases)],
        }
        grid_topology.append(topo_rec)

        meter_rec: JsonDict = {
            "meter_serial": meter_serial,
            "service_point_code": sp_code,
            "manufacturer": mfr,
            "model_code": model_code,
            "iana_timezone": iana_tz,
            "multiplier": 2.0 if is_commercial else 1.0,
            "lifecycle_status": "ENERGIZED",
            "is_solar_bidirectional": is_solar,
            "updated_at_utc": base_iso,
        }
        meter_assets.append(meter_rec)
        meters_by_vendor[vendor].append(meter_rec)
        topology_by_meter[meter_serial] = topo_rec

        meter_hes_bindings.append(
            {
                "meter_serial": meter_serial,
                "hes_vendor": vendor,
                "hes_endpoint_key": endpoint_key,
                "hes_device_id": f"{prefix}-DEV-{seq:05d}",
                "protocol": protocol,
            }
        )

        if idx % 2 == 0:
            order_ts = (base_time_utc + timedelta(minutes=idx)).isoformat()
            service_orders.append(
                {
                    "external_order_id": f"CIS-SO-{seed:02d}{seq:05d}",
                    "service_point_id": sp_code,
                    "order_type": order_types[idx % len(order_types)],
                    "status": "VALIDATED" if idx % 4 == 0 else "RECEIVED",
                    "meter_serial": meter_serial,
                    "premise_id": prem_code,
                    "requested_at_utc": order_ts,
                    "updated_at_utc": order_ts,
                }
            )
        if idx % 4 == 0:
            wo_ts = (base_time_utc + timedelta(minutes=idx + 5)).isoformat()
            work_orders.append(
                {
                    "external_work_order_id": f"EAM-WO-{seed:02d}{seq:05d}",
                    "service_point_id": sp_code,
                    "work_type": work_types[idx % len(work_types)],
                    "status": "DISPATCHED" if idx % 8 == 0 else "OPEN",
                    "priority": (idx % 3) + 1,
                    "meter_serial": meter_serial,
                    "premise_id": prem_code,
                    "assigned_crew": f"CREW-NORTH-{(idx % 5) + 1:02d}",
                    "created_at_utc": wo_ts,
                    "updated_at_utc": wo_ts,
                }
            )

    entities: dict[str, list[JsonDict]] = {
        "Consumers": consumers,
        "Premises": premises,
        "ServicePoints": service_points,
        "GridTopology": grid_topology,
        "MeterAssets": meter_assets,
        "MeterHesBindings": meter_hes_bindings,
        "ServiceOrders": service_orders,
        "WorkOrders": work_orders,
    }
    entity_pk_index = {
        name: {str(rec[ENTITY_PRIMARY_KEYS[name]]): idx for idx, rec in enumerate(records)}
        for name, records in entities.items()
    }
    meters_by_sp: dict[str, list[str]] = {}
    for m_rec in meter_assets:
        sp_key = str(m_rec["service_point_code"])
        meters_by_sp.setdefault(sp_key, []).append(str(m_rec["meter_serial"]))

    return SeededUtilityWorld(
        entities=entities,
        entity_pk_index=entity_pk_index,
        meters_by_sp=meters_by_sp,
        topology_by_meter=topology_by_meter,
        meters_by_vendor=meters_by_vendor,
    )


__all__ = ["SeededUtilityWorld", "build_seeded_utility_world"]
