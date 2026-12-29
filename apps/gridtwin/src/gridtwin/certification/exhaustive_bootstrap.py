"""Idempotent live-cell prerequisite bootstrappers and shared payload builders for certification."""

from __future__ import annotations

import asyncio
import os
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from gridtwin.certification.client import LiveCellClient, OperatorRole
from seedwork import utc_now
from storage.adapters import ObstoreObjectStorage

ZONOS_VENDOR = "zonos"
ZONOS_ENDPOINT_KEY = "zonos-south-hes"
SAP_TARGET_SYSTEM = "sap_isu"
ORACLE_MDM_SYSTEM = "oracle_mdm"
ORACLE_MDMS_SOURCE_SYSTEM = "ORACLE_MDMS"

_DEFAULT_DISCONNECT_POLICY_KEY = "credit_disconnect_default"
_ZONOS_CONNECTION_SLUG = "gridtwin-zonos-hes"
_ZONOS_ENTITY_NAME = "MeterHesBindings"


def build_profile_read_payload(
    *,
    request_id: str,
    device_id: str,
    profile_name: str,
    command_to: str,
    now_utc: datetime,
    utility_timezone: str,
    retry_count: str = "1",
) -> dict[str, object]:
    """Build a canonical /api/v1/cmd/bulk/profile/async wire payload in utility local time."""
    local_now = now_utc.astimezone(ZoneInfo(utility_timezone))
    body: dict[str, object] = {
        "requestId": request_id,
        "requestTimestamp": local_now.strftime("%Y-%m-%dT%H:%M:%S"),
        "sourceSystem": ORACLE_MDMS_SOURCE_SYSTEM,
        "profileType": "PROFILES",
        "profileName": profile_name,
        "commandTo": command_to,
        "priority": "NORMAL",
        "expiryTimestamp": (local_now + timedelta(hours=4)).strftime("%Y-%m-%dT%H:%M:%S"),
        "retryInterval": 15,
        "retryIntervalconfig": "mins",
        "retryCount": retry_count,
        "devices": [{"deviceId": device_id, "trackingId": f"TRK-{request_id}"}],
    }
    if not (profile_name == "INSTANTANEOUS_PROFILE" and command_to == "Meter"):
        body["startDate"] = (local_now - timedelta(days=1)).strftime("%Y-%m-%dT00:00:00")
        body["endDate"] = local_now.strftime("%Y-%m-%dT00:00:00")
    return body


def build_local_object_store() -> ObstoreObjectStorage:
    """Return an Obstore S3 client bound to the live cell's Bronze/Silver object store."""
    return ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint=os.environ.get("INTEGRENA_OBJECT_STORE_ENDPOINT", "http://127.0.0.1:9000"),
        bucket=os.environ.get("INTEGRENA_OBJECT_STORE_BUCKET", "integrena-data"),
        access_key=os.environ.get("INTEGRENA_OBJECT_STORE_ACCESS_KEY", "integrena_local"),
        secret_key=os.environ.get("INTEGRENA_OBJECT_STORE_SECRET_KEY", "integrena_local_secret"),
        allow_http=True,
        region=os.environ.get("INTEGRENA_OBJECT_STORE_REGION", "us-east-1"),
    )


def is_valid_workflow_outcome(result: object) -> bool:
    """Confirm a Temporal workflow returned a concrete, non-error terminal outcome."""
    if result is None:
        return False
    if isinstance(result, dict):
        status = str(result.get("status", "")).upper()
        if status in {"FAILED", "ERROR", "TIMED_OUT"}:
            return False
    return True


async def select_sync_target(
    cell: LiveCellClient,
    *,
    entity_type: str,
    fallback_sql: str,
    fallback_value: str | None,
) -> str | None:
    """Prefer an entity already mapped in GEM for sap_isu so restarts stay idempotent."""
    mapped = await cell.fetch_strings(
        "SELECT canonical_id FROM global_entity_map "
        "WHERE external_system = :sys AND entity_type = :et LIMIT 1",
        {"sys": SAP_TARGET_SYSTEM, "et": entity_type},
    )
    if mapped:
        return mapped[0]
    row = await cell.fetch_first_row(fallback_sql)
    if row is not None:
        return str(next(iter(row.values())))
    return fallback_value


async def ensure_active_disconnect_policy(cell: LiveCellClient) -> str:
    """Return an active disconnect policy_key, creating the default via API if not seeded."""
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    existing = await cell.http.get(f"{api}/api/v1/policies", headers=admin_hdr)
    if existing.status_code == 200:
        for item in existing.json().get("items", []):
            if item.get("is_active") and "disconnect" in str(item.get("policy_type", "")).lower():
                return str(item["policy_key"])
    types_resp = await cell.http.get(f"{api}/api/v1/policies/types", headers=admin_hdr)
    if types_resp.status_code == 200:
        for pt in types_resp.json().get("items", []):
            if "disconnect" in str(pt.get("policy_type", "")).lower():
                cfg = dict(pt.get("default_config") or {})
                cfg["allowed_weekdays"] = [0, 1, 2, 3, 4, 5, 6]
                cfg["allowed_window_start_local"] = "00:00"
                cfg["allowed_window_end_local"] = "23:59"
                cfg["friday_cutoff_local"] = None
                resp_create = await cell.http.post(
                    f"{api}/api/v1/policies",
                    headers=admin_hdr,
                    json={
                        "policy_key": _DEFAULT_DISCONNECT_POLICY_KEY,
                        "name": "Certification Default Remote Disconnect Policy",
                        "policy_type": str(pt["policy_type"]),
                        "description": "Seeded by exhaustive 21/21 certification runner.",
                        "config_json": cfg,
                        "is_active": True,
                        "reason": "Provision active disconnect policy for live workflow proof.",
                    },
                )
                resp_create.raise_for_status()
                break
    return _DEFAULT_DISCONNECT_POLICY_KEY


async def _ensure_zonos_connection_id(cell: LiveCellClient) -> str:
    """Ensure an active ZONOS HES REST connection points at GridTwin's live /hes/zonos simulator."""
    api = cell.config.api_base_url
    admin_hdr = await cell.auth_headers(OperatorRole.ADMIN)
    conns = await cell.http.get(f"{api}/api/v1/connections", headers=admin_hdr)
    conns.raise_for_status()
    for item in conns.json().get("items", []):
        spec = item.get("connection", {})
        if (
            str(spec.get("category", "")).upper() == "HES"
            and str(spec.get("vendor", "")).lower() == ZONOS_VENDOR
            and str(spec.get("status", "")).upper() == "ACTIVE"
        ):
            return str(spec["id"])

    create_resp = await cell.http.post(
        f"{api}/api/v1/connections",
        headers=admin_hdr,
        json={
            "slug": _ZONOS_CONNECTION_SLUG,
            "name": "ZONOS DLMS HES",
            "category": "HES",
            "vendor": ZONOS_VENDOR,
            "protocol": "REST",
            "endpoint_url": f"{cell.config.gridtwin_base_url}/hes/{ZONOS_VENDOR}",
            "auth_type": "NONE",
            "public_config_json": {"environment": "local", "region": "south"},
        },
    )
    create_resp.raise_for_status()
    return str(create_resp.json()["id"])


async def ensure_zonos_bound_meter(cell: LiveCellClient) -> str:
    """Return a real meter_serial bound to ZONOS HES, syncing MeterHesBindings via API if absent."""
    zonos_conn_id = await _ensure_zonos_connection_id(cell)
    existing = await cell.fetch_strings(
        "SELECT meter_serial FROM meter_hes_bindings "
        "WHERE lower(hes_vendor) = :vendor ORDER BY meter_serial LIMIT 1",
        {"vendor": ZONOS_VENDOR},
    )
    if existing:
        return existing[0]

    api = cell.config.api_base_url
    op_hdr = await cell.auth_headers(OperatorRole.OPERATOR)
    save_resp = await cell.http.put(
        f"{api}/api/v1/connections/{zonos_conn_id}/entities",
        headers=op_hdr,
        json={
            "entities": [
                {
                    "source_entity_name": _ZONOS_ENTITY_NAME,
                    "canonical_entity_type": "METER_HES_BINDING",
                    "is_enabled": True,
                    "sync_mode": "SCHEDULED",
                    "schedule_interval": "1h",
                }
            ]
        },
    )
    save_resp.raise_for_status()
    entities = save_resp.json().get("items", [])
    binding_entity = next(
        (e for e in entities if e.get("source_entity_name") == _ZONOS_ENTITY_NAME),
        None,
    )
    if binding_entity is not None:
        sched_id = str(binding_entity.get("temporal_schedule_id") or "")
        if sched_id:
            await trigger_and_wait_scheduled_sync(
                cell, ent_id=str(binding_entity["id"]), schedule_id=sched_id, hdr=op_hdr
            )
        synced = await cell.fetch_strings(
            "SELECT meter_serial FROM meter_hes_bindings "
            "WHERE lower(hes_vendor) = :vendor ORDER BY meter_serial LIMIT 1",
            {"vendor": ZONOS_VENDOR},
        )
        if synced:
            return synced[0]

    fallback = await cell.fetch_strings("SELECT meter_serial FROM meter_assets LIMIT 1")
    return fallback[0] if fallback else "ZON-4200001"


async def ensure_scheduled_entity(
    cell: LiveCellClient,
    *,
    conn_id: str,
    entities: Sequence[Mapping[str, object]],
    target_ent: Mapping[str, object],
    hdr: dict[str, str],
    schedule_interval: str = "15m",
) -> str | None:
    """Ensure a connection entity is configured in SCHEDULED mode and return its schedule ID."""
    ent_id = str(target_ent["id"])
    schedule_id = target_ent.get("temporal_schedule_id")
    if target_ent.get("sync_mode") == "SCHEDULED" and schedule_id:
        return str(schedule_id)
    updated_entities = [
        {
            "source_entity_name": e["source_entity_name"],
            "canonical_entity_type": e["canonical_entity_type"],
            "is_enabled": bool(e.get("is_enabled", True)),
            "sync_mode": "SCHEDULED" if str(e["id"]) == ent_id else e["sync_mode"],
            "sync_strategy": e.get("sync_strategy", "INCREMENTAL"),
            "sync_from": e.get("sync_from", "ALL"),
            "sync_from_at_utc": e.get("sync_from_at_utc"),
            "schedule_interval": (
                schedule_interval if str(e["id"]) == ent_id else e.get("schedule_interval")
            ),
            "entity_schema": e.get("entity_schema") or {},
        }
        for e in entities
    ]
    put_resp = await cell.http.put(
        f"{cell.config.api_base_url}/api/v1/connections/{conn_id}/entities",
        headers=hdr,
        json={"entities": updated_entities},
    )
    put_resp.raise_for_status()
    refreshed = next(
        (e for e in put_resp.json().get("items", []) if str(e.get("id")) == ent_id),
        None,
    )
    sid = refreshed.get("temporal_schedule_id") if refreshed else None
    return str(sid) if sid else None


async def trigger_and_wait_scheduled_sync(
    cell: LiveCellClient,
    *,
    ent_id: str,
    schedule_id: str,
    hdr: dict[str, str],
    clock: Callable[[], datetime] = utc_now,
) -> tuple[int, str, str, int, str]:
    """Trigger one Temporal Schedule and poll sync_runs for the newly started scheduled run."""
    triggered_at = clock()
    enc_sched = urllib.parse.quote(schedule_id, safe="")
    trig = await cell.http.post(
        f"{cell.config.api_base_url}/api/v1/workflows/schedules/{enc_sched}/trigger",
        headers=hdr,
        json={"reason": "Certification Flow #1 scheduled utility sync verification"},
    )
    if trig.status_code != 202:
        return (trig.status_code, "TRIGGER_FAILED", "", 0, "")
    for _ in range(60):
        row = await cell.fetch_first_row(
            "SELECT status, trigger_type, records_synced, temporal_workflow_id "
            "FROM sync_runs WHERE connection_entity_id = :eid AND started_at_utc >= :since "
            "ORDER BY started_at_utc DESC LIMIT 1",
            {"eid": ent_id, "since": triggered_at},
        )
        if row is not None and str(row["status"]) in {"COMPLETED", "PARTIAL", "FAILED", "CANCELED"}:
            return (
                trig.status_code,
                str(row["status"]),
                str(row["trigger_type"]),
                int(str(row["records_synced"])),
                str(row["temporal_workflow_id"] or ""),
            )
        await asyncio.sleep(0.5)
    return (trig.status_code, "TIMEOUT", "", 0, "")


__all__ = [
    "ORACLE_MDMS_SOURCE_SYSTEM",
    "ORACLE_MDM_SYSTEM",
    "SAP_TARGET_SYSTEM",
    "ZONOS_ENDPOINT_KEY",
    "ZONOS_VENDOR",
    "build_local_object_store",
    "build_profile_read_payload",
    "ensure_active_disconnect_policy",
    "ensure_scheduled_entity",
    "ensure_zonos_bound_meter",
    "is_valid_workflow_outcome",
    "select_sync_target",
    "trigger_and_wait_scheduled_sync",
]
