"""Canonical utility entity schemas, FleetScale presets, pagination cursors & mutation contracts."""

from __future__ import annotations

import base64
import binascii
import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

from seedwork import DomainError, JsonDict, Result, ValidationError

DEFAULT_BASE_TIME_UTC = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
MUTATION_HISTORY_LIMIT = 5_000
MAX_DYNAMIC_ORDERS_PER_ENTITY = 2_000

ENTITY_PRIMARY_KEYS: Mapping[str, str] = MappingProxyType(
    {
        "Consumers": "account_number",
        "Premises": "premise_code",
        "ServicePoints": "service_point_code",
        "GridTopology": "service_point_code",
        "MeterAssets": "meter_serial",
        "MeterHesBindings": "meter_serial",
        "ServiceOrders": "external_order_id",
        "WorkOrders": "external_work_order_id",
    }
)
UPSERT_ENTITIES: frozenset[str] = frozenset(
    {"Consumers", "Premises", "ServicePoints", "GridTopology", "MeterAssets", "MeterHesBindings"}
)
HES_VENDORS_ROTATION: tuple[str, ...] = ("landis_gyr", "itron", "siemens", "zonos")
VENDOR_META: Mapping[str, tuple[str, str, str, str, str]] = MappingProxyType(
    {
        "landis_gyr": ("Landis+Gyr", "E650-S4x", "LG", "lg-north-hes", "SFTP"),
        "itron": ("Itron", "OpenWay-Riva", "ITR", "itron-west-hes", "SOAP"),
        "siemens": ("Siemens", "EnergyIP-S3", "SIE", "siemens-east-hes", "REST"),
        "zonos": ("ZONOS", "DLMS-Z4", "ZON", "zonos-south-hes", "REST"),
    }
)

_ENTITY_ALIASES: Mapping[str, str] = MappingProxyType(
    {
        "consumers": "Consumers",
        "consumer": "Consumers",
        "premises": "Premises",
        "premise": "Premises",
        "servicepoints": "ServicePoints",
        "service_points": "ServicePoints",
        "servicepoint": "ServicePoints",
        "gridtopology": "GridTopology",
        "grid_topology": "GridTopology",
        "meterassets": "MeterAssets",
        "meter_assets": "MeterAssets",
        "meters": "MeterAssets",
        "meterhesbindings": "MeterHesBindings",
        "meter_hes_bindings": "MeterHesBindings",
        "serviceorders": "ServiceOrders",
        "service_orders": "ServiceOrders",
        "workorders": "WorkOrders",
        "work_orders": "WorkOrders",
    }
)

ENTITY_SCHEMAS: Mapping[str, JsonDict] = MappingProxyType(
    {
        "Consumers": {
            "name": "Consumers",
            "canonical_entity_type": "CONSUMER",
            "primary_key": "account_number",
            "description": "Authoritative customer and billing account master directory.",
            "fields": [
                {"name": "account_number", "field_type": "string", "nullable": False},
                {"name": "full_name", "field_type": "string", "nullable": False},
                {"name": "consumer_type", "field_type": "string", "nullable": False},
                {"name": "email", "field_type": "string", "nullable": True},
                {"name": "phone", "field_type": "string", "nullable": True},
                {"name": "billing_cycle", "field_type": "string", "nullable": True},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        "Premises": {
            "name": "Premises",
            "canonical_entity_type": "PREMISE",
            "primary_key": "premise_code",
            "description": "Physical service premises and geographic location directory.",
            "fields": [
                {"name": "premise_code", "field_type": "string", "nullable": False},
                {"name": "street_address", "field_type": "string", "nullable": True},
                {"name": "city", "field_type": "string", "nullable": True},
                {"name": "state_region", "field_type": "string", "nullable": True},
                {"name": "postal_code", "field_type": "string", "nullable": True},
                {"name": "premise_type", "field_type": "string", "nullable": True},
            ],
        },
        "ServicePoints": {
            "name": "ServicePoints",
            "canonical_entity_type": "SERVICE_POINT",
            "primary_key": "service_point_code",
            "description": "Physical utility delivery points linking Premises and Consumer accounts.",
            "fields": [
                {"name": "service_point_code", "field_type": "string", "nullable": False},
                {"name": "premise_code", "field_type": "string", "nullable": True},
                {"name": "account_number", "field_type": "string", "nullable": True},
                {"name": "commodity_type", "field_type": "string", "nullable": False},
                {"name": "voltage_level", "field_type": "string", "nullable": True},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        "GridTopology": {
            "name": "GridTopology",
            "canonical_entity_type": "GRID_TOPOLOGY",
            "primary_key": "service_point_code",
            "description": "Electrical distribution feeder, substation, and transformer hierarchy.",
            "fields": [
                {"name": "service_point_code", "field_type": "string", "nullable": False},
                {"name": "substation_id", "field_type": "string", "nullable": True},
                {"name": "feeder_id", "field_type": "string", "nullable": True},
                {"name": "transformer_id", "field_type": "string", "nullable": True},
                {"name": "phase_configuration", "field_type": "string", "nullable": True},
            ],
        },
        "MeterAssets": {
            "name": "MeterAssets",
            "canonical_entity_type": "METER_ASSET",
            "primary_key": "meter_serial",
            "description": "Authoritative meter hardware registry (SCD Type-2) with CT/PT & timezone specs.",
            "fields": [
                {"name": "meter_serial", "field_type": "string", "nullable": False},
                {"name": "service_point_code", "field_type": "string", "nullable": True},
                {"name": "manufacturer", "field_type": "string", "nullable": True},
                {"name": "model_code", "field_type": "string", "nullable": True},
                {"name": "iana_timezone", "field_type": "string", "nullable": False},
                {"name": "multiplier", "field_type": "number", "nullable": False},
                {"name": "lifecycle_status", "field_type": "string", "nullable": False},
            ],
        },
        "MeterHesBindings": {
            "name": "MeterHesBindings",
            "canonical_entity_type": "METER_HES_BINDING",
            "primary_key": "meter_serial",
            "description": "Active Head-End System device routing bindings per meter serial.",
            "fields": [
                {"name": "meter_serial", "field_type": "string", "nullable": False},
                {"name": "hes_vendor", "field_type": "string", "nullable": False},
                {"name": "hes_endpoint_key", "field_type": "string", "nullable": False},
                {"name": "hes_device_id", "field_type": "string", "nullable": False},
                {"name": "protocol", "field_type": "string", "nullable": False},
            ],
        },
        "ServiceOrders": {
            "name": "ServiceOrders",
            "canonical_entity_type": "SERVICE_ORDER",
            "primary_key": "external_order_id",
            "description": "CIS/ERP connect, disconnect, and meter-exchange service orders.",
            "fields": [
                {"name": "external_order_id", "field_type": "string", "nullable": False},
                {"name": "service_point_id", "field_type": "string", "nullable": False},
                {"name": "order_type", "field_type": "string", "nullable": False},
                {"name": "status", "field_type": "string", "nullable": False},
                {"name": "meter_serial", "field_type": "string", "nullable": True},
                {"name": "premise_id", "field_type": "string", "nullable": True},
            ],
        },
        "WorkOrders": {
            "name": "WorkOrders",
            "canonical_entity_type": "WORK_ORDER",
            "primary_key": "external_work_order_id",
            "description": "Field crew inspection, repair, and replacement work orders.",
            "fields": [
                {"name": "external_work_order_id", "field_type": "string", "nullable": False},
                {"name": "service_point_id", "field_type": "string", "nullable": False},
                {"name": "work_type", "field_type": "string", "nullable": False},
                {"name": "status", "field_type": "string", "nullable": False},
                {"name": "priority", "field_type": "integer", "nullable": False},
                {"name": "meter_serial", "field_type": "string", "nullable": True},
                {"name": "assigned_crew", "field_type": "string", "nullable": True},
            ],
        },
    }
)


class FleetScale(StrEnum):
    """Preset fleet sizes for deterministic UtilityAssetRegistry generation."""

    MINI = "MINI"
    STANDARD = "STANDARD"
    HIGH_VOLUME = "HIGH_VOLUME"

    @property
    def meter_count(self) -> int:
        if self is FleetScale.MINI:
            return 20
        if self is FleetScale.STANDARD:
            return 200
        return 5_000


DEFAULT_LOCAL_SIMULATOR_SCALE: FleetScale = FleetScale.STANDARD
DEFAULT_LOCAL_SIMULATOR_SEED: int = 42


@dataclass(frozen=True)
class EntityPageSlice:
    """One opaque-cursor paginated entity slice returned by UtilityAssetRegistry."""

    entity_name: str
    records: tuple[JsonDict, ...]
    previous_cursor: str | None
    next_cursor: str | None
    has_more: bool


@dataclass(frozen=True)
class MutationEvent:
    """Bounded change-log entry capturing one deterministic registry mutation."""

    seq: int
    entity_name: str
    record: JsonDict
    recorded_at_utc: datetime


def encode_cursor(offset: int) -> str:
    """Encode a non-negative integer offset into an opaque URL-safe base64 cursor."""
    raw = json.dumps({"o": offset}, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_cursor(cursor: str) -> Result[int, DomainError]:
    """Decode and strictly validate an opaque base64 pagination cursor."""
    cleaned = cursor.strip()
    if not cleaned:
        return Result.ok(0)
    try:
        padded = cleaned + "=" * (-len(cleaned) % 4)
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        decoded: object = json.loads(raw.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, ValueError):
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message=f"Malformed pagination cursor '{cleaned}'.",
                remediation_hint="Pass the exact opaque next_cursor returned by the previous page.",
            )
        )
    if not isinstance(decoded, dict):
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message="Pagination cursor payload must decode to an object.",
                remediation_hint="Pass the exact opaque next_cursor returned by the previous page.",
            )
        )
    offset = decoded.get("o")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        return Result.fail(
            ValidationError(
                code="INVALID_CURSOR",
                message="Pagination cursor offset must be a non-negative integer.",
                remediation_hint="Pass a valid cursor or omit cursor to start from offset 0.",
            )
        )
    return Result.ok(offset)


def canonicalize_entity_name(entity_name: str) -> str | None:
    """Resolve case-insensitive or snake_case entity names to their canonical name."""
    return _ENTITY_ALIASES.get(entity_name.strip().lower())
