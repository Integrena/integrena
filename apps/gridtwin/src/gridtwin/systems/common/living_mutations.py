"""Pure deterministic multi-entity mutation builders for living GridTwin utility ticks."""

from __future__ import annotations

from seedwork import JsonDict


def build_cis_onboarding_bundle(
    *,
    tick_seq: int,
    idx: int,
    iso_ts: str,
) -> tuple[JsonDict, JsonDict, JsonDict]:
    """Build FK-consistent (Consumer, Premise, ServicePoint) records for one SAP IS-U tick."""
    seq_tag = f"T{tick_seq:05d}-{idx + 1:04d}"
    acct_num = f"ACCT-SIM-{seq_tag}"
    prem_code = f"PREM-SIM-{seq_tag}"
    sp_code = f"SP-SIM-{seq_tag}"
    is_commercial = (tick_seq + idx) % 5 == 0

    consumer_rec: JsonDict = {
        "account_number": acct_num,
        "full_name": (
            f"Simulated Commercial Facility {seq_tag}"
            if is_commercial
            else f"Simulated Utility Customer {seq_tag}"
        ),
        "consumer_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
        "email": f"sim-{tick_seq:05d}-{idx + 1:04d}@example-utility.test",
        "phone": f"+1-512-555-{(tick_seq * 13 + idx) % 10000:04d}",
        "billing_cycle": f"CYCLE-{((tick_seq + idx) % 4) + 1:02d}",
        "lifecycle_status": "ACTIVE",
        "updated_at_utc": iso_ts,
    }
    premise_rec: JsonDict = {
        "premise_code": prem_code,
        "street_address": f"{2000 + tick_seq} Living Grid Blvd #{idx + 1}",
        "city": "Austin",
        "state_region": "TX",
        "postal_code": f"787{((tick_seq + idx) % 89) + 10:02d}",
        "premise_type": "COMMERCIAL" if is_commercial else "RESIDENTIAL",
        "updated_at_utc": iso_ts,
    }
    service_point_rec: JsonDict = {
        "service_point_code": sp_code,
        "premise_code": prem_code,
        "account_number": acct_num,
        "commodity_type": "ELECTRIC",
        "voltage_level": "480V" if is_commercial else "240V",
        "lifecycle_status": "ENERGIZED",
        "updated_at_utc": iso_ts,
    }
    return consumer_rec, premise_rec, service_point_rec


def build_eam_meter_asset_mutation(
    *,
    tick_seq: int,
    idx: int,
    sp_code: str,
    iso_ts: str,
) -> JsonDict:
    """Build a realistic newly commissioned MeterAsset record for one Maximo EAM tick."""
    seq_tag = f"T{tick_seq:05d}-{idx + 1:04d}"
    return {
        "meter_serial": f"MTR-SIM-{seq_tag}",
        "service_point_code": sp_code,
        "manufacturer": "ZONOS" if (tick_seq + idx) % 2 == 0 else "Landis+Gyr",
        "model_code": "ZNS-DLMS-3P" if (tick_seq + idx) % 2 == 0 else "E650-S4x",
        "iana_timezone": "Asia/Kolkata",
        "multiplier": 1.0,
        "lifecycle_status": "ENERGIZED",
        "is_solar_bidirectional": (tick_seq + idx) % 4 == 0,
        "updated_at_utc": iso_ts,
    }


__all__ = [
    "build_cis_onboarding_bundle",
    "build_eam_meter_asset_mutation",
]
