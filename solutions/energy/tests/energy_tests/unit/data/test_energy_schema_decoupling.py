"""Architecture guard ensuring Energy tables never hold SQL FKs to append-only platform ledgers."""

from __future__ import annotations

import pytest

from database import Base
from energy.data.tables import register_tables

_APPEND_ONLY_PLATFORM_TABLES: frozenset[str] = frozenset(
    {
        "delivery_ledger",
        "raw_event_audit",
        "trace_events",
        "audit_log",
    }
)

_ENERGY_TABLES: frozenset[str] = frozenset(
    {
        "meter_assets",
        "batch_manifests",
        "extraction_jobs",
        "extraction_slices",
        "meter_events",
        "service_orders",
        "work_orders",
        "consumers",
        "premises",
        "service_points",
        "meter_hes_bindings",
        "grid_topology",
        "utility_calendar_events",
        "device_command_batches",
        "device_commands",
        "obis_code_definitions",
        "profile_read_batches",
        "profile_read_commands",
    }
)


@pytest.mark.unit
def test_energy_tables_have_zero_foreign_keys_to_append_only_platform_ledgers() -> None:
    """Retention & partitioning of platform ledgers must never lock or cascade into solution tables."""
    register_tables()
    violations: list[str] = []
    for table_name in sorted(_ENERGY_TABLES):
        table = Base.metadata.tables[table_name]
        for fk in table.foreign_keys:
            target_table = fk.column.table.name
            if target_table in _APPEND_ONLY_PLATFORM_TABLES:
                violations.append(
                    f"{table_name}.{fk.parent.name} -> {target_table}.{fk.column.name}"
                )
    assert violations == [], (
        "Energy tables must reference append-only platform audit/ledger tables via indexed logical IDs "
        f"rather than SQL ForeignKeys: {violations}"
    )
