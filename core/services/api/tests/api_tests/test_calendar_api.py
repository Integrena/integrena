"""Layer-1 API tests for the generic Platform Operational Calendar router."""

from __future__ import annotations

from datetime import date

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime
from audit import PlatformAuditAction
from calendars import OperationalCalendarEvent
from seedwork import DomainError, Result

from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness


class _InMemoryCalendarRepo:
    def __init__(self) -> None:
        self.events: dict[str, OperationalCalendarEvent] = {}

    async def list_events(
        self,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        active_only: bool = True,
        scope_key: str | None = None,
        limit: int = 200,
        offset: int = 0,
    ) -> tuple[OperationalCalendarEvent, ...]:
        items = list(self.events.values())
        if active_only:
            items = [e for e in items if e.is_active]
        if start_date is not None:
            items = [e for e in items if e.event_date >= start_date]
        if end_date is not None:
            items = [e for e in items if e.event_date <= end_date]
        if scope_key is not None and scope_key.strip():
            clean = scope_key.strip()
            items = [e for e in items if e.matches_scope(clean)]
        ordered = sorted(items, key=lambda e: (e.event_date, e.name, e.id))
        return tuple(ordered[max(0, offset) : max(0, offset) + max(1, limit)])

    async def get_by_id(self, event_id: str) -> OperationalCalendarEvent | None:
        return self.events.get(event_id.strip())

    async def save(
        self, event: OperationalCalendarEvent
    ) -> Result[OperationalCalendarEvent, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)

    async def delete(self, event_id: str) -> Result[bool, DomainError]:
        return Result.ok(self.events.pop(event_id.strip(), None) is not None)


def _build_calendar_client() -> tuple[TestClient, OidcTestHarness, InMemoryPlatformOpsStore]:
    harness = OidcTestHarness()
    ops_store = InMemoryPlatformOpsStore()
    runtime = ApiRuntime(
        authz_runtime=harness.authz_runtime,
        platform_ops_store=ops_store,
        calendar_repo=_InMemoryCalendarRepo(),
    )
    app = create_app(runtime=runtime, manifests=())
    return TestClient(app), harness, ops_store


@pytest.mark.unit
def test_calendar_events_crud_lifecycle() -> None:
    client, harness, ops_store = _build_calendar_client()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_headers = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}
    admin_headers = {"Authorization": f"Bearer {harness.mint_token('usr_replay_admin')}"}

    created = client.post(
        "/api/v1/calendar/events",
        headers=op_headers,
        json={
            "event_date": "2026-07-04",
            "kind": "EMERGENCY_MORATORIUM",
            "name": "Regional Heat Advisory",
            "scope_key": "REGION-WEST-01",
            "reason": "Weather service issued extreme heat advisory",
        },
    )
    assert created.status_code == 201, created.text
    event_id = created.json()["id"]
    assert event_id.startswith("ig_cal_")
    assert created.json()["scope_key"] == "REGION-WEST-01"

    listed = client.get(
        "/api/v1/calendar/events",
        headers=viewer_headers,
        params={"start_date": "2026-07-01", "end_date": "2026-07-31"},
    )
    assert listed.status_code == 200
    assert len(listed.json()["items"]) == 1
    assert listed.json()["items"][0]["scope_key"] == "REGION-WEST-01"

    denied = client.delete(
        f"/api/v1/calendar/events/{event_id}",
        headers=op_headers,
        params={"reason": "Advisory expired early"},
    )
    assert denied.status_code == 403

    deleted = client.delete(
        f"/api/v1/calendar/events/{event_id}",
        headers=admin_headers,
        params={"reason": "Advisory expired early"},
    )
    assert deleted.status_code == 200
    assert deleted.json() == {"deleted": True, "event_id": event_id}

    missing = client.delete(
        f"/api/v1/calendar/events/{event_id}",
        headers=admin_headers,
        params={"reason": "Duplicate delete attempt"},
    )
    assert missing.status_code == 404

    actions = [entry.action for entry in ops_store.audit_entries]
    assert PlatformAuditAction.CALENDAR_EVENT_CREATE.value in actions
    assert PlatformAuditAction.CALENDAR_EVENT_DELETE.value in actions


@pytest.mark.unit
def test_calendar_events_rejects_inverted_date_range() -> None:
    client, harness, _ = _build_calendar_client()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}

    res = client.get(
        "/api/v1/calendar/events",
        headers=viewer_headers,
        params={"start_date": "2026-08-10", "end_date": "2026-08-01"},
    )
    assert res.status_code == 422
    assert res.json()["detail"]["code"] == "INVALID_DATE_RANGE"


@pytest.mark.unit
def test_calendar_events_enforces_pagination_bounds() -> None:
    client, harness, _ = _build_calendar_client()
    viewer_headers = {"Authorization": f"Bearer {harness.mint_token('usr_viewer')}"}
    op_headers = {"Authorization": f"Bearer {harness.mint_token('usr_operator')}"}

    for day, title in (("2026-09-01", "Event A"), ("2026-09-02", "Event B")):
        created = client.post(
            "/api/v1/calendar/events",
            headers=op_headers,
            json={
                "event_date": day,
                "kind": "PUBLIC_HOLIDAY",
                "name": title,
                "reason": "Seed calendar pagination test",
            },
        )
        assert created.status_code == 201

    paged = client.get(
        "/api/v1/calendar/events",
        headers=viewer_headers,
        params={"limit": 1, "offset": 1},
    )
    assert paged.status_code == 200
    assert [item["name"] for item in paged.json()["items"]] == ["Event B"]

    too_large = client.get(
        "/api/v1/calendar/events",
        headers=viewer_headers,
        params={"limit": 501},
    )
    assert too_large.status_code == 422
