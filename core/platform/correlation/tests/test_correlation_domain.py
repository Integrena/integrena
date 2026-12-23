"""Pure unit tests for correlation.domain.WorkflowCorrelation (zero mocks, zero I/O)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from correlation import WorkflowCorrelation

_BASE_TIME = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)


def _fixed_clock() -> datetime:
    return _BASE_TIME


@pytest.mark.unit
def test_create_populates_normalized_defaults() -> None:
    record = WorkflowCorrelation.create(
        module_name=" Energy ",
        correlation_key=" cmd-100 ",
        workflow_id="wf-remote-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        vendor=" ZONOS ",
        connection_id=" conn-1 ",
        clock=_fixed_clock,
    )
    assert record.id.startswith("corr_")
    assert record.module_name == "energy"
    assert record.correlation_key == "cmd-100"
    assert record.vendor == "zonos"
    assert record.connection_id == "conn-1"
    assert record.is_terminal is False
    assert record.late_signal_count == 0
    assert record.created_at_utc == _BASE_TIME


@pytest.mark.unit
def test_with_secondary_key_updates_timestamp() -> None:
    later = _BASE_TIME + timedelta(minutes=5)
    record = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-100",
        workflow_id="wf-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=_fixed_clock,
    )
    updated = record.with_secondary_key(" hes-ext-99 ", clock=lambda: later)
    assert updated.secondary_key == "hes-ext-99"
    assert updated.updated_at_utc == later


@pytest.mark.unit
def test_mark_terminal_sets_terminal_flag() -> None:
    later = _BASE_TIME + timedelta(minutes=10)
    record = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-100",
        workflow_id="wf-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=_fixed_clock,
    )
    terminal = record.mark_terminal(clock=lambda: later)
    assert terminal.is_terminal is True
    assert terminal.updated_at_utc == later


@pytest.mark.unit
def test_record_late_signal_increments_counter() -> None:
    later = _BASE_TIME + timedelta(minutes=20)
    record = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-100",
        workflow_id="wf-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=_fixed_clock,
    )
    updated = record.record_late_signal({"status": "ACK"}, received_at_utc=later)
    assert updated.late_signal_count == 1
    assert updated.last_late_signal_at_utc == later
    assert updated.last_late_payload_json == {"status": "ACK"}


@pytest.mark.unit
def test_matches_scope_enforces_connection_ownership() -> None:
    record = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-100",
        workflow_id="wf-1",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        connection_id="conn-a",
        vendor="zonos",
        clock=_fixed_clock,
    )
    assert record.matches_scope(connection_id="conn-a", vendor="ZONOS") is True
    assert record.matches_scope(connection_id="conn-b") is False
    assert record.matches_scope(vendor="itron") is False

    unbound = WorkflowCorrelation.create(
        module_name="energy",
        correlation_key="cmd-101",
        workflow_id="wf-2",
        workflow_type="energy.RemoteDisconnectBatchWorkflow",
        signal_name="hes_command_result",
        clock=_fixed_clock,
    )
    assert unbound.matches_scope(vendor="zonos") is False
    assert unbound.matches_scope(connection_id="conn-a") is False
    assert unbound.matches_scope() is True


@pytest.mark.unit
def test_blank_required_fields_raise_value_error() -> None:
    with pytest.raises(ValueError, match="module_name"):
        WorkflowCorrelation.create(
            module_name="   ",
            correlation_key="cmd-1",
            workflow_id="wf-1",
            workflow_type="wf.Type",
            signal_name="sig",
            clock=_fixed_clock,
        )


@pytest.mark.unit
def test_negative_late_signal_count_raises_value_error() -> None:
    with pytest.raises(ValueError, match="late_signal_count"):
        WorkflowCorrelation(
            id="corr_1",
            module_name="energy",
            correlation_key="cmd-1",
            workflow_id="wf-1",
            workflow_type="wf.Type",
            signal_name="sig",
            created_at_utc=_BASE_TIME,
            updated_at_utc=_BASE_TIME,
            late_signal_count=-1,
        )


@pytest.mark.unit
def test_overlong_optional_field_raises_value_error() -> None:
    with pytest.raises(ValueError, match="vendor"):
        WorkflowCorrelation.create(
            module_name="energy",
            correlation_key="cmd-1",
            workflow_id="wf-1",
            workflow_type="wf.Type",
            signal_name="sig",
            vendor="x" * 65,
            clock=_fixed_clock,
        )


@pytest.mark.unit
def test_naive_timestamp_raises_value_error() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        WorkflowCorrelation(
            id="corr_1",
            module_name="energy",
            correlation_key="cmd-1",
            workflow_id="wf-1",
            workflow_type="wf.Type",
            signal_name="sig",
            created_at_utc=datetime(2026, 6, 1, 12, 0, 0),
            updated_at_utc=_BASE_TIME,
        )
