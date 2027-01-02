"""Pure JSON checkpoint serialization codecs for GridTwin topology and causality state."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime

from gridtwin.domain.assets import (
    BillingAccountState,
    CommsState,
    MeterBreakerState,
    MeterDynamicState,
    OutageAssetType,
    OutageIncidentRecord,
    PremiseClass,
)
from gridtwin.domain.topology import (
    FeederBreakerState,
    FeederState,
    Scd2TopologyEdge,
    SubstationState,
    TransformerState,
    TransformerStatus,
)
from seedwork import JsonDict, JsonValue


def _as_float(val: JsonValue | None, default: float) -> float:
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return float(val)
    if isinstance(val, str):
        return float(val)
    return default


def _as_int(val: JsonValue | None, default: int) -> int:
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    if isinstance(val, str):
        return int(val)
    return default


def _as_str_tuple(val: JsonValue | None) -> tuple[str, ...]:
    if isinstance(val, list):
        return tuple(str(item) for item in val)
    return ()


def serialize_topology_state(
    *,
    substations: Mapping[str, SubstationState],
    feeders: Mapping[str, FeederState],
    transformers: Mapping[str, TransformerState],
    edges_by_sp: Mapping[str, Sequence[Scd2TopologyEdge]],
) -> JsonDict:
    """Serialize topology entities and SCD Type-2 edge history to JSON."""
    return {
        "substations": [s.to_json_dict() for s in substations.values()],
        "feeders": [f.to_json_dict() for f in feeders.values()],
        "transformers": [t.to_json_dict() for t in transformers.values()],
        "scd2_edges": {
            sp: [edge.to_json_dict() for edge in history] for sp, history in edges_by_sp.items()
        },
    }


def deserialize_topology_state(
    payload: JsonDict,
) -> tuple[
    dict[str, SubstationState],
    dict[str, FeederState],
    dict[str, TransformerState],
    dict[str, list[Scd2TopologyEdge]],
]:
    """Deserialize topology entities and SCD Type-2 edge history from JSON."""
    substations: dict[str, SubstationState] = {}
    raw_subs = payload.get("substations", [])
    if isinstance(raw_subs, list):
        for item in raw_subs:
            if not isinstance(item, dict):
                continue
            sub_id = str(item["substation_id"])
            substations[sub_id] = SubstationState(
                substation_id=sub_id,
                nominal_voltage_kv=_as_float(item.get("nominal_voltage_kv"), 13.8),
                feeder_loss_factor=_as_float(item.get("feeder_loss_factor"), 0.025),
            )

    feeders: dict[str, FeederState] = {}
    raw_feeders = payload.get("feeders", [])
    if isinstance(raw_feeders, list):
        for item in raw_feeders:
            if not isinstance(item, dict):
                continue
            fdr_id = str(item["feeder_id"])
            feeders[fdr_id] = FeederState(
                feeder_id=fdr_id,
                substation_id=str(item["substation_id"]),
                breaker_state=FeederBreakerState(str(item["breaker_state"])),
                weather_zone=str(item.get("weather_zone", "ZONE-NORTH")),
            )

    transformers: dict[str, TransformerState] = {}
    raw_txs = payload.get("transformers", [])
    if isinstance(raw_txs, list):
        for item in raw_txs:
            if not isinstance(item, dict):
                continue
            tx_id = str(item["transformer_id"])
            transformers[tx_id] = TransformerState(
                transformer_id=tx_id,
                feeder_id=str(item["feeder_id"]),
                substation_id=str(item["substation_id"]),
                rated_kva=_as_float(item.get("rated_kva"), 75.0),
                tech_loss_factor=_as_float(item.get("tech_loss_factor"), 0.03),
                oil_temp_c=_as_float(item.get("oil_temp_c"), 48.0),
                tap_position=_as_int(item.get("tap_position"), 0),
                status=TransformerStatus(str(item["status"])),
            )

    edges_by_sp: dict[str, list[Scd2TopologyEdge]] = {}
    raw_edges = payload.get("scd2_edges", {})
    if isinstance(raw_edges, dict):
        for sp_code, items in raw_edges.items():
            if not isinstance(items, list):
                continue
            edges_by_sp[str(sp_code)] = [
                Scd2TopologyEdge(
                    service_point_code=str(e["service_point_code"]),
                    substation_id=str(e["substation_id"]),
                    feeder_id=str(e["feeder_id"]),
                    transformer_id=str(e["transformer_id"]),
                    phase_configuration=str(e["phase_configuration"]),
                    valid_from_utc=datetime.fromisoformat(str(e["valid_from_utc"])),
                    valid_to_utc=(
                        datetime.fromisoformat(str(e["valid_to_utc"]))
                        if e.get("valid_to_utc") is not None
                        else None
                    ),
                )
                for e in items
                if isinstance(e, dict)
            ]

    return substations, feeders, transformers, edges_by_sp


def serialize_causality_state(
    *,
    meters: Mapping[str, MeterDynamicState],
    billing: Mapping[str, BillingAccountState],
    outages: Sequence[OutageIncidentRecord],
    outage_seq: int,
) -> JsonDict:
    """Serialize dynamic meter, billing, and outage state to JSON."""
    return {
        "meters": [m.to_json_dict() for m in meters.values()],
        "billing": [b.to_json_dict() for b in billing.values()],
        "outages": [o.to_json_dict() for o in outages],
        "outage_seq": outage_seq,
    }


def deserialize_causality_state(
    payload: JsonDict,
) -> tuple[
    dict[str, MeterDynamicState],
    dict[str, BillingAccountState],
    list[OutageIncidentRecord],
    int | None,
]:
    """Deserialize dynamic meter, billing, and outage state from JSON."""
    meters: dict[str, MeterDynamicState] = {}
    raw_meters = payload.get("meters", [])
    if isinstance(raw_meters, list):
        for item in raw_meters:
            if not isinstance(item, dict):
                continue
            serial = str(item["meter_serial"])
            meters[serial] = MeterDynamicState(
                meter_serial=serial,
                service_point_code=str(item["service_point_code"]),
                account_number=str(item.get("account_number", "")),
                hes_vendor=str(item.get("hes_vendor", "landis_gyr")),
                premise_class=PremiseClass(str(item.get("premise_class", "RESIDENTIAL"))),
                iana_timezone=str(item.get("iana_timezone", "America/Chicago")),
                ct_pt_multiplier=_as_float(item.get("ct_pt_multiplier"), 1.0),
                is_solar_bidirectional=bool(item.get("is_solar_bidirectional", False)),
                has_ev_charger=bool(item.get("has_ev_charger", False)),
                medical_baseline=bool(item.get("medical_baseline", False)),
                breaker_state=MeterBreakerState(str(item.get("breaker_state", "CLOSED"))),
                comms_state=CommsState(str(item.get("comms_state", "ONLINE"))),
                theft_bypass_ratio=_as_float(item.get("theft_bypass_ratio"), 0.0),
                last_register_kwh=_as_float(item.get("last_register_kwh"), 10_000.0),
                variance_factor=_as_float(item.get("variance_factor"), 1.0),
            )

    billing: dict[str, BillingAccountState] = {}
    raw_billing = payload.get("billing", [])
    if isinstance(raw_billing, list):
        for item in raw_billing:
            if not isinstance(item, dict):
                continue
            acct = str(item["account_number"])
            billing[acct] = BillingAccountState(
                account_number=acct,
                arrears_usd=_as_float(item.get("arrears_usd"), 0.0),
                is_paid_in_full=bool(item.get("is_paid_in_full", False)),
                is_life_support=bool(item.get("is_life_support", False)),
                is_critical_infrastructure=bool(item.get("is_critical_infrastructure", False)),
                has_active_dispute_or_payment_plan=bool(
                    item.get("has_active_dispute_or_payment_plan", False)
                ),
                last_payment_utc=(
                    datetime.fromisoformat(str(item["last_payment_utc"]))
                    if item.get("last_payment_utc") is not None
                    else None
                ),
            )

    outages: list[OutageIncidentRecord] = []
    raw_outages = payload.get("outages", [])
    if isinstance(raw_outages, list):
        for item in raw_outages:
            if not isinstance(item, dict):
                continue
            outages.append(
                OutageIncidentRecord(
                    outage_id=str(item["outage_id"]),
                    asset_type=OutageAssetType(str(item["asset_type"])),
                    asset_id=str(item["asset_id"]),
                    affected_meter_serials=_as_str_tuple(item.get("affected_meter_serials")),
                    started_at_utc=datetime.fromisoformat(str(item["started_at_utc"])),
                    restored_at_utc=(
                        datetime.fromisoformat(str(item["restored_at_utc"]))
                        if item.get("restored_at_utc") is not None
                        else None
                    ),
                    root_cause_code=str(item.get("root_cause_code", "EQUIPMENT_FAULT")),
                    is_major_event=bool(item.get("is_major_event", False)),
                )
            )

    raw_seq = payload.get("outage_seq")
    outage_seq = raw_seq if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) else None
    return meters, billing, outages, outage_seq


__all__ = [
    "deserialize_causality_state",
    "deserialize_topology_state",
    "serialize_causality_state",
    "serialize_topology_state",
]
