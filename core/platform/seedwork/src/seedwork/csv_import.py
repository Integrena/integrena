"""Pure industry-agnostic bounded CSV parser for bulk admin reference-data imports."""

from __future__ import annotations

import csv
import io
from collections.abc import Collection
from enum import StrEnum

from seedwork.errors import DomainError, ValidationError
from seedwork.result import Result


class CsvImportErrorCode(StrEnum):
    """Typed validation error codes for bounded CSV bulk imports."""

    CSV_EMPTY = "CSV_EMPTY"
    CSV_MISSING_COLUMNS = "CSV_MISSING_COLUMNS"
    CSV_ROW_LIMIT_EXCEEDED = "CSV_ROW_LIMIT_EXCEEDED"
    CSV_PARSE_ERROR = "CSV_PARSE_ERROR"


def parse_bounded_csv_rows(
    csv_text: str,
    *,
    max_rows: int,
    required_columns: Collection[str] = (),
) -> Result[tuple[dict[str, str], ...], DomainError]:
    """Parse UTF-8 CSV text into normalized lowercase header-keyed row dicts with strict row cap.

    Strips UTF-8 BOM, trims header whitespace, lowercases column names, skips blank rows,
    verifies required headers, and fails closed if the row count exceeds ``max_rows``.
    """
    if max_rows <= 0:
        raise ValueError("max_rows must be > 0")
    cleaned = csv_text.lstrip("\ufeff").strip()
    if not cleaned:
        return Result.fail(
            ValidationError(
                code=CsvImportErrorCode.CSV_EMPTY.value,
                message="CSV payload is empty.",
                remediation_hint="Provide a CSV header row followed by at least one data row.",
            )
        )

    try:
        reader = csv.DictReader(io.StringIO(cleaned))
        raw_fieldnames = reader.fieldnames
        if not raw_fieldnames:
            return Result.fail(
                ValidationError(
                    code=CsvImportErrorCode.CSV_EMPTY.value,
                    message="CSV payload has no header columns.",
                    remediation_hint="Include a header row naming every column.",
                )
            )
        normalized_headers = tuple(name.strip().lower() for name in raw_fieldnames if name)
        required_lower = {col.strip().lower() for col in required_columns if col.strip()}
        missing = sorted(required_lower - set(normalized_headers))
        if missing:
            return Result.fail(
                ValidationError(
                    code=CsvImportErrorCode.CSV_MISSING_COLUMNS.value,
                    message=f"CSV header is missing required column(s): {', '.join(missing)}.",
                    remediation_hint="Add all required header columns and retry the import.",
                )
            )

        rows: list[dict[str, str]] = []
        for raw_row in reader:
            normalized_row: dict[str, str] = {}
            for key, value in raw_row.items():
                if key is None:
                    continue
                norm_key = key.strip().lower()
                if not norm_key:
                    continue
                normalized_row[norm_key] = (value or "").strip()
            if not any(normalized_row.values()):
                continue
            rows.append(normalized_row)
            if len(rows) > max_rows:
                return Result.fail(
                    ValidationError(
                        code=CsvImportErrorCode.CSV_ROW_LIMIT_EXCEEDED.value,
                        message=f"CSV import exceeds the maximum of {max_rows} rows per request.",
                        remediation_hint=f"Split the file into batches of at most {max_rows} rows.",
                    )
                )
    except csv.Error as exc:
        return Result.fail(
            ValidationError(
                code=CsvImportErrorCode.CSV_PARSE_ERROR.value,
                message=f"Malformed CSV payload: {exc}",
                remediation_hint="Verify CSV quoting and line endings before retrying.",
            )
        )

    if not rows:
        return Result.fail(
            ValidationError(
                code=CsvImportErrorCode.CSV_EMPTY.value,
                message="CSV payload contains a header row but zero non-empty data rows.",
                remediation_hint="Include at least one data row below the header.",
            )
        )
    return Result.ok(tuple(rows))


__all__ = [
    "CsvImportErrorCode",
    "parse_bounded_csv_rows",
]
