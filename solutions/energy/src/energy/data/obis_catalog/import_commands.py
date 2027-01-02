"""Bounded bulk CSV/JSON OBIS import use case (<= 1,000 rows, atomic validation, dry-run)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from audit import (
    OperatorAuditActorPort,
    OperatorAuditLogAppenderPort,
    append_operator_audit,
    validate_operator_reason,
)
from energy.data.obis_catalog.commands import OBIS_AUDIT_RESOURCE_TYPE
from energy.domain.models import (
    MAX_OBIS_IMPORT_ROWS,
    STANDARD_VENDOR_SCOPE_LABEL,
    EnergyAuditAction,
    ObisCatalogErrorCode,
    ObisCatalogProviderPort,
    ObisCatalogRepositoryPort,
    ObisCategory,
    ObisCodeDefinition,
)
from seedwork import DomainError, Result, ValidationError, parse_bounded_csv_rows, utc_now

_REQUIRED_CSV_COLUMNS = (
    "obis_code",
    "display_name",
    "plain_english_description",
    "category",
    "unit",
)


@dataclass(frozen=True)
class ImportObisCodeItem:
    obis_code: str
    display_name: str
    plain_english_description: str
    category: str
    unit: str
    unit_label: str = ""
    vendor_scope: str | None = None
    reading_kind: str | None = None
    tariff_tier: int | None = None
    applicable_profiles: tuple[str, ...] = ()
    is_diagnostic_sentinel: bool = False
    is_active: bool = True


class ImportExecutionMode(StrEnum):
    """Explicit execution mode for bulk OBIS imports (eliminates boolean control coupling)."""

    DRY_RUN = "DRY_RUN"
    COMMIT = "COMMIT"


@dataclass(frozen=True)
class ImportObisCodesCommand:
    reason: str
    items: tuple[ImportObisCodeItem, ...] = ()
    csv_text: str | None = None
    mode: ImportExecutionMode = ImportExecutionMode.COMMIT


@dataclass(frozen=True)
class ImportObisCodesResultDTO:
    dry_run: bool
    total_rows: int
    created_count: int
    updated_count: int
    preview: tuple[ObisCodeDefinition, ...]


def _parse_bool_flag(raw: str, *, default: bool) -> bool:
    cleaned = raw.strip().lower()
    if not cleaned:
        return default
    return cleaned in {"1", "true", "yes", "y"}


def _parse_csv_import_items(csv_text: str) -> Result[tuple[ImportObisCodeItem, ...], DomainError]:
    parsed = parse_bounded_csv_rows(
        csv_text,
        max_rows=MAX_OBIS_IMPORT_ROWS,
        required_columns=_REQUIRED_CSV_COLUMNS,
    )
    if parsed.is_err:
        return Result.fail(parsed.unwrap_err())

    items: list[ImportObisCodeItem] = []
    for idx, row in enumerate(parsed.unwrap(), start=1):
        raw_tier = row.get("tariff_tier", "")
        parsed_tier: int | None = None
        if raw_tier:
            try:
                parsed_tier = int(raw_tier)
            except ValueError:
                return Result.fail(
                    ValidationError(
                        code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                        message=f"CSV row {idx}: tariff_tier '{raw_tier}' is not an integer.",
                        remediation_hint="Provide an integer tariff_tier between 0 and 255 or leave blank.",
                    )
                )
        raw_profiles = row.get("applicable_profiles", "")
        profiles = tuple(
            part.strip() for part in raw_profiles.replace("|", ";").split(";") if part.strip()
        )
        items.append(
            ImportObisCodeItem(
                obis_code=row.get("obis_code", ""),
                display_name=row.get("display_name", ""),
                plain_english_description=row.get("plain_english_description", ""),
                category=row.get("category", ""),
                unit=row.get("unit", ""),
                unit_label=row.get("unit_label", ""),
                vendor_scope=row.get("vendor_scope") or None,
                reading_kind=row.get("reading_kind") or None,
                tariff_tier=parsed_tier,
                applicable_profiles=profiles,
                is_diagnostic_sentinel=_parse_bool_flag(
                    row.get("is_diagnostic_sentinel", ""), default=False
                ),
                is_active=_parse_bool_flag(row.get("is_active", ""), default=True),
            )
        )
    return Result.ok(tuple(items))


class ImportObisCodesUseCase:
    """Bounded bulk CSV/JSON OBIS import (<= 1,000 rows, atomic validation, dry-run preview)."""

    def __init__(
        self,
        *,
        repo: ObisCatalogRepositoryPort,
        platform_ops_store: OperatorAuditLogAppenderPort,
        provider: ObisCatalogProviderPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = repo
        self._ops = platform_ops_store
        self._provider = provider
        self._clock = clock

    async def execute(
        self,
        command: ImportObisCodesCommand,
        *,
        operator: OperatorAuditActorPort,
    ) -> Result[ImportObisCodesResultDTO, DomainError]:
        reason_res = validate_operator_reason(command.reason)
        if reason_res.is_err:
            return Result.fail(reason_res.unwrap_err())
        clean_reason = reason_res.unwrap()

        if command.csv_text is not None and command.items:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                    message="Provide either 'items' or 'csv_text', not both in the same request.",
                    remediation_hint="Submit JSON items or a CSV string in separate import calls.",
                )
            )

        if command.csv_text is not None:
            csv_res = _parse_csv_import_items(command.csv_text)
            if csv_res.is_err:
                return Result.fail(csv_res.unwrap_err())
            raw_items = csv_res.unwrap()
        else:
            raw_items = command.items

        if not raw_items:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.OBIS_IMPORT_EMPTY.value,
                    message="Import payload contains zero OBIS code definitions.",
                    remediation_hint="Provide at least one OBIS definition via items or csv_text.",
                )
            )
        if len(raw_items) > MAX_OBIS_IMPORT_ROWS:
            return Result.fail(
                ValidationError(
                    code=ObisCatalogErrorCode.OBIS_IMPORT_LIMIT_EXCEEDED.value,
                    message=f"Bulk import exceeds maximum of {MAX_OBIS_IMPORT_ROWS} rows per request.",
                    remediation_hint=f"Split the import into batches of <= {MAX_OBIS_IMPORT_ROWS} rows.",
                )
            )

        now = self._clock()
        validated: list[ObisCodeDefinition] = []
        seen_keys: set[tuple[str, str | None]] = set()
        for idx, item in enumerate(raw_items, start=1):
            try:
                category = ObisCategory(item.category.strip().upper())
            except ValueError:
                allowed = ", ".join(c.value for c in ObisCategory)
                return Result.fail(
                    ValidationError(
                        code=ObisCatalogErrorCode.INVALID_OBIS_DEFINITION.value,
                        message=f"Row {idx}: unknown OBIS category '{item.category}'.",
                        remediation_hint=f"Use one of: {allowed}.",
                    )
                )
            built = ObisCodeDefinition.create(
                raw_obis_code=item.obis_code,
                display_name=item.display_name,
                plain_english_description=item.plain_english_description,
                category=category,
                unit=item.unit,
                unit_label=item.unit_label or item.unit,
                now_utc=now,
                actor=operator.subject,
                vendor_scope=item.vendor_scope,
                reading_kind=item.reading_kind,
                tariff_tier=item.tariff_tier,
                applicable_profiles=item.applicable_profiles,
                is_diagnostic_sentinel=item.is_diagnostic_sentinel,
                is_builtin=False,
                is_active=item.is_active,
            )
            if built.is_err:
                err = built.unwrap_err()
                return Result.fail(
                    ValidationError(
                        code=err.code,
                        message=f"Row {idx}: {err.message}",
                        remediation_hint=err.remediation_hint,
                    )
                )
            definition = built.unwrap()
            dedupe_key = (definition.obis_code_canonical, definition.vendor_scope)
            if dedupe_key in seen_keys:
                scope_label = definition.vendor_scope or STANDARD_VENDOR_SCOPE_LABEL
                return Result.fail(
                    ValidationError(
                        code=ObisCatalogErrorCode.OBIS_CODE_ALREADY_EXISTS.value,
                        message=(
                            f"Row {idx}: duplicate OBIS code '{definition.obis_code_dotted}' "
                            f"for scope '{scope_label}' within the same import batch."
                        ),
                        remediation_hint="Deduplicate rows by (obis_code, vendor_scope) before importing.",
                    )
                )
            seen_keys.add(dedupe_key)
            validated.append(definition)

        if command.mode is ImportExecutionMode.DRY_RUN:
            return Result.ok(
                ImportObisCodesResultDTO(
                    dry_run=True,
                    total_rows=len(validated),
                    created_count=0,
                    updated_count=0,
                    preview=tuple(validated[:25]),
                )
            )

        audit_res = await append_operator_audit(
            self._ops,
            operator=operator,
            action=EnergyAuditAction.OBIS_CODE_IMPORT.value,
            resource_type=OBIS_AUDIT_RESOURCE_TYPE,
            resource_id=f"bulk_import_{len(validated)}_rows",
            reason=clean_reason,
            now=now,
            metadata={
                "row_count": str(len(validated)),
                "format": "csv" if command.csv_text is not None else "json",
            },
        )
        if audit_res.is_err:
            return Result.fail(audit_res.unwrap_err())

        upsert_res = await self._repo.upsert_many(validated)
        if upsert_res.is_err:
            return Result.fail(upsert_res.unwrap_err())
        created_count, updated_count = upsert_res.unwrap()
        if self._provider is not None:
            self._provider.invalidate_cache()
        return Result.ok(
            ImportObisCodesResultDTO(
                dry_run=False,
                total_rows=len(validated),
                created_count=created_count,
                updated_count=updated_count,
                preview=tuple(validated[:25]),
            )
        )


__all__ = [
    "ImportExecutionMode",
    "ImportObisCodeItem",
    "ImportObisCodesCommand",
    "ImportObisCodesResultDTO",
    "ImportObisCodesUseCase",
]
