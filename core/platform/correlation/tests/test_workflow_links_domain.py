"""Layer-1 pure unit tests for generic workflow link domain models and cursor codecs."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from correlation._links_mapping import decode_link_cursor, encode_link_cursor
from correlation.links_domain import (
    WORKFLOW_LINK_ID_PREFIX,
    WorkflowLink,
    WorkflowLinkBindOutcome,
    WorkflowLinkBindStatus,
    WorkflowLinkKind,
    WorkflowLinkStatus,
    WorkflowLinkStatusCounts,
)
from correlation.links_ports import WorkflowLinkErrorCode

_NOW = datetime(2026, 8, 15, 10, 0, 0, tzinfo=UTC)


@pytest.mark.unit
def test_workflow_link_create_normalizes_identifiers_timestamps() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    local_now = datetime(2026, 8, 15, 15, 30, 0, tzinfo=ist)
    expires = local_now + timedelta(minutes=15)

    link = WorkflowLink.create(
        module_name="  Billing  ",
        root_workflow_id="  wf-root-1  ",
        parent_workflow_id="  wf-parent-1  ",
        parent_workflow_type="  billing.OrderDispatchWorkflow  ",
        child_workflow_type="  billing.OrderCallbackWorkflow  ",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        correlation_key="  corr-1001  ",
        secondary_key="  ext-ref-9  ",
        item_label="  Order #1001  ",
        waiting_on_label="  Partner System  ",
        connection_id="  conn-partner-1  ",
        vendor="  PartnerVendor  ",
        expires_at_utc=expires,
        clock=lambda: local_now,
    )

    assert link.id.startswith(WORKFLOW_LINK_ID_PREFIX)
    assert link.module_name == "billing"
    assert link.root_workflow_id == "wf-root-1"
    assert link.parent_workflow_id == "wf-parent-1"
    assert link.parent_workflow_type == "billing.OrderDispatchWorkflow"
    assert link.child_workflow_type == "billing.OrderCallbackWorkflow"
    assert link.child_workflow_id is None
    assert link.status is WorkflowLinkStatus.WAITING
    assert link.correlation_key == "corr-1001"
    assert link.secondary_key == "ext-ref-9"
    assert link.item_label == "Order #1001"
    assert link.waiting_on_label == "Partner System"
    assert link.connection_id == "conn-partner-1"
    assert link.vendor == "partnervendor"
    assert link.created_at_utc == _NOW
    assert link.expires_at_utc == _NOW + timedelta(minutes=15)


@pytest.mark.unit
def test_workflow_link_create_sets_linked_timestamp_when_child_known() -> None:
    link = WorkflowLink.create(
        module_name="billing",
        root_workflow_id="wf-root",
        parent_workflow_id="wf-root",
        parent_workflow_type="billing.BatchWorkflow",
        child_workflow_id="wf-child-1",
        child_workflow_type="billing.ItemWorkflow",
        link_kind=WorkflowLinkKind.CHILD_WORKFLOW,
        status=WorkflowLinkStatus.RUNNING,
        correlation_key="item-1",
        clock=lambda: _NOW,
    )
    assert link.child_workflow_id == "wf-child-1"
    assert link.linked_at_utc == _NOW
    assert link.completed_at_utc is None


@pytest.mark.unit
def test_workflow_link_rejects_blank_required_fields() -> None:
    with pytest.raises(ValueError, match="module_name"):
        WorkflowLink.create(
            module_name="   ",
            root_workflow_id="wf-root",
            parent_workflow_id="wf-parent",
            parent_workflow_type="billing.Dispatch",
            link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
            correlation_key="k1",
            clock=lambda: _NOW,
        )

    with pytest.raises(ValueError, match="correlation_key"):
        WorkflowLink.create(
            module_name="billing",
            root_workflow_id="wf-root",
            parent_workflow_id="wf-parent",
            parent_workflow_type="billing.Dispatch",
            link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
            correlation_key=" ",
            clock=lambda: _NOW,
        )


@pytest.mark.unit
def test_workflow_link_matches_scope_enforces_connection_vendor() -> None:
    link = WorkflowLink.create(
        module_name="billing",
        root_workflow_id="wf-root",
        parent_workflow_id="wf-root",
        parent_workflow_type="billing.Dispatch",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        correlation_key="job-42",
        connection_id="conn-a",
        vendor="vendor-alpha",
        clock=lambda: _NOW,
    )
    assert link.matches_scope(connection_id="conn-a", vendor="VENDOR-ALPHA") is True
    assert link.matches_scope(connection_id="conn-a", vendor=None) is True
    assert link.matches_scope(connection_id=None, vendor="vendor-alpha") is True
    assert link.matches_scope(connection_id="conn-b", vendor="vendor-alpha") is False
    assert link.matches_scope(connection_id="conn-a", vendor="vendor-beta") is False
    assert link.matches_scope(connection_id="   ", vendor="vendor-alpha") is False
    assert link.matches_scope(connection_id="conn-a", vendor="   ") is False


@pytest.mark.unit
def test_workflow_link_enforces_status_child_kind_invariants() -> None:
    with pytest.raises(ValueError, match="LATE_CALLBACK_SUPPRESSED"):
        WorkflowLink.create(
            module_name="billing",
            root_workflow_id="wf-root",
            parent_workflow_id="wf-root",
            parent_workflow_type="billing.Dispatch",
            link_kind=WorkflowLinkKind.LATE_CALLBACK_SUPPRESSED,
            status=WorkflowLinkStatus.WAITING,
            correlation_key="job-42",
            clock=lambda: _NOW,
        )

    with pytest.raises(ValueError, match="child_workflow_id"):
        WorkflowLink.create(
            module_name="billing",
            root_workflow_id="wf-root",
            parent_workflow_id="wf-root",
            parent_workflow_type="billing.Dispatch",
            link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
            status=WorkflowLinkStatus.RUNNING,
            child_workflow_id="   ",
            correlation_key="job-43",
            clock=lambda: _NOW,
        )

    waiting = WorkflowLink.create(
        module_name="billing",
        root_workflow_id="wf-root",
        parent_workflow_id="wf-root",
        parent_workflow_type="billing.Dispatch",
        link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
        status=WorkflowLinkStatus.WAITING,
        child_workflow_id="   ",
        correlation_key="job-44",
        clock=lambda: _NOW,
    )
    assert waiting.child_workflow_id is None
    assert waiting.linked_at_utc is None


@pytest.mark.unit
def test_workflow_link_bind_outcome_requires_link_except_not_found() -> None:
    not_found = WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.NOT_FOUND)
    assert not_found.link is None

    with pytest.raises(ValueError, match="requires a WorkflowLink"):
        WorkflowLinkBindOutcome(status=WorkflowLinkBindStatus.BOUND, link=None)


@pytest.mark.unit
def test_workflow_link_status_counts_computes_total() -> None:
    counts = WorkflowLinkStatusCounts(
        waiting=3,
        running=2,
        completed=5,
        failed=1,
        expired=4,
        late_suppressed=2,
    )
    assert counts.total == 17


@pytest.mark.unit
def test_link_cursor_round_trips_rejects_malformed_tokens() -> None:
    encoded = encode_link_cursor(_NOW, "wlk_01JABC123")
    decoded = decode_link_cursor(encoded)
    assert decoded.is_ok and decoded.unwrap() == (_NOW, "wlk_01JABC123")
    assert decode_link_cursor(None).unwrap() is None
    assert decode_link_cursor("").unwrap() is None

    bad = decode_link_cursor("not-valid-base64!!!")
    assert bad.is_err
    assert bad.unwrap_err().code == WorkflowLinkErrorCode.INVALID_CURSOR.value

    naive_tok = base64.urlsafe_b64encode(
        json.dumps({"ts": "2026-08-15T10:00:00", "id": "wlk_1"}).encode()
    ).decode("ascii")
    naive_res = decode_link_cursor(naive_tok)
    assert naive_res.is_err
    assert naive_res.unwrap_err().code == WorkflowLinkErrorCode.INVALID_CURSOR.value
