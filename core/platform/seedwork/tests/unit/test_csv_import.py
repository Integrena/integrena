"""Pure unit tests for seedwork.csv_import.parse_bounded_csv_rows."""

from __future__ import annotations

import pytest

from seedwork import CsvImportErrorCode, parse_bounded_csv_rows


@pytest.mark.unit
def test_parse_bounded_csv_rows_strips_bom_normalizes_headers() -> None:
    payload = "\ufeff ITEM_CODE , Display_Name , Unit \nITEM-001, Widget Alpha , pcs \n\n  , , \n"
    res = parse_bounded_csv_rows(
        payload,
        max_rows=10,
        required_columns=("item_code", "display_name"),
    )
    assert res.is_ok
    rows = res.unwrap()
    assert len(rows) == 1
    assert rows[0] == {
        "item_code": "ITEM-001",
        "display_name": "Widget Alpha",
        "unit": "pcs",
    }


@pytest.mark.unit
def test_parse_bounded_csv_rows_rejects_empty_payload() -> None:
    res = parse_bounded_csv_rows("   \n  ", max_rows=10)
    assert res.is_err
    assert res.unwrap_err().code == CsvImportErrorCode.CSV_EMPTY.value


@pytest.mark.unit
def test_parse_bounded_csv_rows_rejects_header_only_payload() -> None:
    res = parse_bounded_csv_rows("code,name\n\n", max_rows=10, required_columns=("code",))
    assert res.is_err
    assert res.unwrap_err().code == CsvImportErrorCode.CSV_EMPTY.value


@pytest.mark.unit
def test_parse_bounded_csv_rows_rejects_missing_required_columns() -> None:
    res = parse_bounded_csv_rows(
        "code,unit\nITEM-001,pcs\n",
        max_rows=10,
        required_columns=("code", "display_name"),
    )
    assert res.is_err
    assert res.unwrap_err().code == CsvImportErrorCode.CSV_MISSING_COLUMNS.value


@pytest.mark.unit
def test_parse_bounded_csv_rows_rejects_exceeding_row_limit() -> None:
    payload = "code\na\nb\nc\n"
    res = parse_bounded_csv_rows(payload, max_rows=2, required_columns=("code",))
    assert res.is_err
    assert res.unwrap_err().code == CsvImportErrorCode.CSV_ROW_LIMIT_EXCEEDED.value
