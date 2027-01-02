"""Pure unit tests for OperatorAuditEntry invariants, resource ID validation, and audit append."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

import pytest

from audit import (
    OperatorAuditEntry,
    PlatformAuditAction,
    append_operator_audit,
    validate_audit_resource_id,
)
from seedwork import DomainError, Result, TransientError


@dataclass(frozen=True)
class _StubAuditActor:
    subject: str = "usr_admin"

    def audit_context_metadata(self) -> dict[str, str]:
        return {"org_unit_id": "opco_root"}


class _StubAuditLogAppender:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail
        self.entries: list[OperatorAuditEntry] = []

    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        if self._fail:
            return Result.fail(TransientError(code="DB_DOWN", message="audit DB offline"))
        self.entries.append(entry)
        return Result.ok(entry)


@pytest.mark.unit
def test_operator_audit_entry_validates_all_required_fields() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    valid = OperatorAuditEntry.create(
        actor_subject="usr_admin",
        action="REPLAY",
        resource_type="batch",
        resource_id="ig_bat_1",
        reason="INC-100",
        metadata={"k": "v"},
        created_at_utc=now,
    )
    assert valid.id.startswith("ig_aud_")
    assert valid.metadata == {"k": "v"}

    bad_cases = (
        (" ", "a", "b", "c", "d", "e"),
        ("ig_aud_1", " ", "b", "c", "d", "e"),
        ("ig_aud_1", "a", " ", "c", "d", "e"),
        ("ig_aud_1", "a", "b", " ", "d", "e"),
        ("ig_aud_1", "a", "b", "c", " ", "e"),
        ("ig_aud_1", "a", "b", "c", "d", " "),
    )
    for eid, actor, action, rtype, rid, reason in bad_cases:
        with pytest.raises(ValueError):
            OperatorAuditEntry(
                id=eid,
                actor_subject=actor,
                action=action,
                resource_type=rtype,
                resource_id=rid,
                reason=reason,
                created_at_utc=now,
            )


@pytest.mark.unit
def test_validate_audit_resource_id_rejects_blank_or_oversized() -> None:
    assert validate_audit_resource_id("   ", field_name="id", code="BAD_ID").is_err
    assert validate_audit_resource_id("x" * 129, field_name="id", code="BAD_ID").is_err
    ok = validate_audit_resource_id("  ig_res_1  ", field_name="id", code="BAD_ID")
    assert ok.is_ok and ok.unwrap() == "ig_res_1"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_append_operator_audit_fails_closed_when_unwired_or_failing() -> None:
    actor = _StubAuditActor()
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)

    unwired = await append_operator_audit(
        None,
        operator=actor,
        action=PlatformAuditAction.PII_RECORD_VIEW,
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
    )
    assert unwired.is_err and unwired.unwrap_err().code == "AUDIT_STORE_UNAVAILABLE"

    failed = await append_operator_audit(
        _StubAuditLogAppender(fail=True),
        operator=actor,
        action="CUSTOM_ACTION",
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
    )
    assert failed.is_err and failed.unwrap_err().code == "DB_DOWN"

    appender = _StubAuditLogAppender()
    ok = await append_operator_audit(
        appender,
        operator=actor,
        action=PlatformAuditAction.PII_RECORD_VIEW,
        resource_type="data:consumers",
        resource_id="ig_con_1",
        reason="Audit check",
        now=now,
        metadata={"entity_key": "consumers"},
    )
    assert ok.is_ok
    assert len(appender.entries) == 1
    assert appender.entries[0].metadata == {"org_unit_id": "opco_root", "entity_key": "consumers"}
