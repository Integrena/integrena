"""Safe row-targeted Quarantine Parquet override helpers and MeterAsset snapshot loader."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

import pyarrow as pa

from energy.entities.models import HesVendor, MeterAssetRepositoryPort
from energy.logic.vee.schemas.arrow_schemas import meter_assets_to_arrow_table
from seedwork import DomainError, JsonDict, Result, ValidationError

_QUARANTINE_SELECTOR_KEYS: frozenset[str] = frozenset(
    {
        "target_meter_serial",
        "target_row_indices",
        "match",
        "apply_to_all_rows",
        "field_overrides",
        "set",
    }
)


@dataclass(frozen=True)
class _ColumnCoercer:
    """Typed Arrow column coercion specification for editable Quarantine columns."""

    arrow_type: pa.DataType
    coerce: Callable[[object], object | None]


def _coerce_str(value: object) -> object | None:
    if isinstance(value, (str, int, float)) and not isinstance(value, bool):
        return str(value)
    return None


def _coerce_float(value: object) -> object | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    return None


def _coerce_int(value: object) -> object | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return int(value)
    return None


_STR_COERCER = _ColumnCoercer(arrow_type=pa.string(), coerce=_coerce_str)
_FLOAT_COERCER = _ColumnCoercer(arrow_type=pa.float64(), coerce=_coerce_float)
_INT32_COERCER = _ColumnCoercer(arrow_type=pa.int32(), coerce=_coerce_int)
_INT64_COERCER = _ColumnCoercer(arrow_type=pa.int64(), coerce=_coerce_int)

_EDITABLE_QUARANTINE_COERCERS: Mapping[str, _ColumnCoercer] = MappingProxyType(
    {
        "meter_serial": _STR_COERCER,
        "service_point_code": _STR_COERCER,
        "profile_type": _STR_COERCER,
        "obis_code": _STR_COERCER,
        "raw_captured_at": _STR_COERCER,
        "raw_measured_at": _STR_COERCER,
        "raw_value": _STR_COERCER,
        "unit": _STR_COERCER,
        "vendor_quality_flag": _STR_COERCER,
        "voltage_v": _FLOAT_COERCER,
        "interval_minutes": _INT32_COERCER,
        "revision": _INT32_COERCER,
        "reading_reason": _INT32_COERCER,
        "data_source": _INT32_COERCER,
        "status_word": _INT64_COERCER,
    }
)


class RepositoryMeterAssetSnapshot:
    """Lazy MeterAssetSnapshotPort backed by MeterAssetRepositoryPort for replay Pre-VEE."""

    def __init__(self, repo: MeterAssetRepositoryPort | None) -> None:
        self._repo = repo

    async def load_assets_table(
        self,
        meter_serials: frozenset[str] | None = None,
    ) -> Result[pa.Table, DomainError]:
        if self._repo is None or not meter_serials:
            return Result.ok(meter_assets_to_arrow_table(()))
        snapshots = await self._repo.list_vee_snapshots_by_serials(sorted(meter_serials))
        table = await asyncio.to_thread(meter_assets_to_arrow_table, tuple(snapshots))
        return Result.ok(table)


def extract_unique_serials(table: pa.Table) -> frozenset[str]:
    if table.num_rows == 0 or "meter_serial" not in table.column_names:
        return frozenset()
    return frozenset(
        str(val).strip()
        for val in table["meter_serial"].to_pylist()
        if val is not None and str(val).strip()
    )


def parse_vendor_slug(raw: str) -> HesVendor | str:
    cleaned = raw.strip().lower()
    try:
        return HesVendor(cleaned)
    except ValueError:
        return cleaned


def _resolve_quarantine_target_indices(
    table: pa.Table,
    payload_override: JsonDict,
) -> Result[frozenset[int], DomainError]:
    num_rows = table.num_rows
    if num_rows == 0:
        return Result.ok(frozenset())

    apply_all = payload_override.get("apply_to_all_rows") is True
    raw_indices = payload_override.get("target_row_indices")
    target_serial = payload_override.get("target_meter_serial")
    raw_match = payload_override.get("match")

    has_selector = (
        apply_all
        or isinstance(raw_indices, list)
        or (isinstance(target_serial, str) and bool(target_serial.strip()))
        or (isinstance(raw_match, Mapping) and len(raw_match) > 0)
    )
    if num_rows > 1 and not has_selector:
        return Result.fail(
            ValidationError(
                code="AMBIGUOUS_QUARANTINE_OVERRIDE",
                message=(
                    f"Quarantine artifact contains {num_rows} rows; payload_override must target "
                    "specific rows via 'target_meter_serial', 'match', 'target_row_indices', or "
                    "explicit 'apply_to_all_rows': true."
                ),
                remediation_hint=(
                    "Supply {'target_meter_serial': '<old>', 'field_overrides': {'meter_serial': '<new>'}}."
                ),
            )
        )
    if apply_all or (num_rows == 1 and not has_selector):
        return Result.ok(frozenset(range(num_rows)))

    matched: set[int] = set(range(num_rows))
    if isinstance(raw_indices, list):
        explicit: set[int] = {
            idx
            for idx in raw_indices
            if isinstance(idx, int) and not isinstance(idx, bool) and 0 <= idx < num_rows
        }
        matched &= explicit

    rows_py = table.to_pylist()
    if isinstance(target_serial, str) and target_serial.strip():
        needle = target_serial.strip()
        matched &= {
            i for i, row in enumerate(rows_py) if str(row.get("meter_serial") or "") == needle
        }

    if isinstance(raw_match, Mapping):
        for col_name, expected in raw_match.items():
            matched &= {
                i
                for i, row in enumerate(rows_py)
                if str(row.get(str(col_name)) or "") == str(expected)
            }

    return Result.ok(frozenset(matched))


def apply_quarantine_overrides(
    table: pa.Table,
    payload_override: JsonDict | None,
) -> Result[tuple[pa.Table, bool], DomainError]:
    if not payload_override or table.num_rows == 0:
        return Result.ok((table, False))

    raw_overrides = payload_override.get("field_overrides") or payload_override.get("set")
    overrides: Mapping[str, object] = (
        raw_overrides
        if isinstance(raw_overrides, Mapping)
        else {k: v for k, v in payload_override.items() if k not in _QUARANTINE_SELECTOR_KEYS}
    )
    if not overrides:
        return Result.ok((table, False))

    indices_res = _resolve_quarantine_target_indices(table, payload_override)
    if indices_res.is_err:
        return Result.fail(indices_res.unwrap_err())
    target_indices = indices_res.unwrap()
    if not target_indices:
        return Result.ok((table, False))

    updated = table
    changed = False
    for col_name, override_val in overrides.items():
        if col_name not in updated.column_names:
            continue
        coercer = _EDITABLE_QUARANTINE_COERCERS.get(col_name)
        if coercer is None:
            continue
        coerced = coercer.coerce(override_val)
        if coerced is None:
            continue
        col_idx = updated.column_names.index(col_name)
        existing_vals = updated.column(col_idx).to_pylist()
        new_vals = [
            coerced if row_i in target_indices else cur for row_i, cur in enumerate(existing_vals)
        ]
        updated = updated.set_column(col_idx, col_name, pa.array(new_vals, type=coercer.arrow_type))
        changed = True
    return Result.ok((updated, changed))
