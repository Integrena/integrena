"""Unit tests for raw_event_audit source-scope SQL predicate builder."""

from __future__ import annotations

import pytest
from sqlalchemy import ColumnElement

from audit import RawEventSourceScope
from audit._raw_event_queries import build_source_scope_predicate


def _compile_sql(expr: ColumnElement[bool]) -> str:
    return str(expr.compile(compile_kwargs={"literal_binds": True}))


@pytest.mark.unit
def test_build_source_scope_predicate_handles_empty_specific_wildcard() -> None:
    assert build_source_scope_predicate(()) is None
    assert build_source_scope_predicate((RawEventSourceScope("   ", "a"),)) is None

    single = build_source_scope_predicate(
        (
            RawEventSourceScope("sap-hook", "consumer.updated"),
            RawEventSourceScope("sap-hook", "consumer.created"),
        )
    )
    assert single is not None
    sql_single = _compile_sql(single)
    assert "raw_event_audit.source_system = 'sap-hook'" in sql_single
    assert (
        "lower(raw_event_audit.event_type) IN ('consumer.created', 'consumer.updated')"
        in sql_single
    )

    mixed = build_source_scope_predicate(
        (
            RawEventSourceScope("sap-hook", "consumer.updated"),
            RawEventSourceScope("sap-hook", "*"),
            RawEventSourceScope("crm-hook", "account.synced"),
        )
    )
    assert mixed is not None
    sql_mixed = _compile_sql(mixed)
    assert "raw_event_audit.source_system = 'sap-hook' OR " in sql_mixed
    assert "raw_event_audit.source_system = 'crm-hook'" in sql_mixed
