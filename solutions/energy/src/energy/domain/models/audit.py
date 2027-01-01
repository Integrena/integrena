"""Energy Operations Cockpit read snapshots and Energy-specific audit actions."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class EnergyAuditAction(StrEnum):
    """Energy-specific operator mutation actions recorded in platform audit_log."""

    QUARANTINE_REPROCESS = "QUARANTINE_REPROCESS"
    EXTRACTION_SLICE_REPLAY = "EXTRACTION_SLICE_REPLAY"
    DISCONNECT_BATCH_CANCEL = "DISCONNECT_BATCH_CANCEL"
    OBIS_CODE_CREATE = "OBIS_CODE_CREATE"
    OBIS_CODE_UPDATE = "OBIS_CODE_UPDATE"
    OBIS_CODE_DELETE = "OBIS_CODE_DELETE"
    OBIS_CODE_IMPORT = "OBIS_CODE_IMPORT"
    ENTITY_MAP_PII_READ = "ENTITY_MAP_PII_READ"
    ENTITY_MAP_GROUP_MERGE = "ENTITY_MAP_GROUP_MERGE"
    ENTITY_SYNC_ROUTE_UPSERT = "ENTITY_SYNC_ROUTE_UPSERT"
    ENTITY_SYNC_ROUTE_TOGGLE = "ENTITY_SYNC_ROUTE_TOGGLE"
    ENTITY_SYNC_ROUTE_DELETE = "ENTITY_SYNC_ROUTE_DELETE"
    ENTITY_SYNC_INITIAL_PUSH = "ENTITY_SYNC_INITIAL_PUSH"


@dataclass(frozen=True)
class EnergyHealthMetricsSnapshot:
    """Aggregated 24-hour Energy-only health counters composed with platform delivery counts at API."""

    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    duplicate_rows_24h: int = 0
    open_outage_events: int = 0
    escalated_outage_events_24h: int = 0
    outage_events_24h: int = 0


@dataclass(frozen=True)
class OpsHealthMetricsSnapshot:
    """Aggregated 24-hour operational health counters for the Energy Operations Cockpit."""

    raw_rows_24h: int
    valid_rows_24h: int
    quarantined_rows_24h: int
    active_extraction_jobs: int
    open_meter_events: int
    escalated_meter_events: int
    failed_deliveries_24h: int
    duplicate_rows_24h: int = 0
    open_outage_events: int = 0
    escalated_outage_events_24h: int = 0
    outage_events_24h: int = 0
