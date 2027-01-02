"""Typed in-memory NotificationUnitOfWorkPort and fixture factories for unit tests."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from types import TracebackType

from notification import (
    AlertCategory,
    CooldownBucketOutcome,
    DeliveryStatus,
    NotificationChannel,
    NotificationDelivery,
    NotificationInboxItem,
    NotificationRecord,
    NotificationRoute,
    NotificationSeverity,
    NotificationTemplate,
    UserNotificationPreference,
)

from ._notification_factories import make_delivery, make_record


class MemoryNotificationState:
    """In-memory backing state shared across fake notification repositories."""

    def __init__(self) -> None:
        self.routes: dict[str, NotificationRoute] = {}
        self.templates: dict[tuple[str, NotificationChannel], NotificationTemplate] = {}
        self.buckets: dict[tuple[str, str, int], tuple[str, int, datetime]] = {}
        self.records: dict[str, NotificationRecord] = {}
        self.deliveries: dict[str, NotificationDelivery] = {}
        self.preferences: dict[
            tuple[str, str, NotificationChannel], UserNotificationPreference
        ] = {}
        self.read_ids: set[str] = set()
        self.acked_ids: set[str] = set()
        self.cooldown_buckets_to_purge: int = 0
        self.simulate_idempotency_race: bool = False


class _RouteRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def list_enabled_for_event(self, event_type: str) -> tuple[NotificationRoute, ...]:
        return tuple(
            r for r in self._state.routes.values() if r.event_type == event_type and r.enabled
        )

    async def list_all(self) -> tuple[NotificationRoute, ...]:
        return tuple(self._state.routes.values())

    async def get_by_id(self, route_id: str) -> NotificationRoute | None:
        return self._state.routes.get(route_id)

    async def upsert(self, route: NotificationRoute) -> NotificationRoute:
        self._state.routes[route.id] = route
        return route

    async def delete(self, route_id: str) -> bool:
        return self._state.routes.pop(route_id, None) is not None


class _TemplateRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def get_template(
        self, event_type: str, channel: NotificationChannel
    ) -> NotificationTemplate | None:
        return self._state.templates.get((event_type, channel))

    async def upsert(self, template: NotificationTemplate) -> NotificationTemplate:
        self._state.templates[(template.event_type, template.channel)] = template
        return template


class _CooldownRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def claim_or_suppress(
        self,
        *,
        route_id: str,
        dedup_key: str,
        bucket_epoch: int,
        candidate_notification_id: str,
        occurred_at: datetime,
    ) -> CooldownBucketOutcome:
        key = (route_id, dedup_key, bucket_epoch)
        existing = self._state.buckets.get(key)
        if existing is None:
            self._state.buckets[key] = (candidate_notification_id, 0, occurred_at)
            return CooldownBucketOutcome(True, candidate_notification_id, 0)
        first_id, count, _prev = existing
        self._state.buckets[key] = (first_id, count + 1, occurred_at)
        return CooldownBucketOutcome(False, first_id, count + 1)

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        _ = cutoff
        removed = min(self._state.cooldown_buckets_to_purge, limit)
        self._state.cooldown_buckets_to_purge -= removed
        return removed


class _RecordRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def get_by_id(self, notification_id: str) -> NotificationRecord | None:
        return self._state.records.get(notification_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> NotificationRecord | None:
        for rec in self._state.records.values():
            if rec.idempotency_key == idempotency_key:
                return rec
        return None

    async def insert(self, record: NotificationRecord) -> NotificationRecord:
        self._state.records[record.id] = record
        return record

    async def insert_if_absent(self, record: NotificationRecord) -> tuple[bool, NotificationRecord]:
        existing = await self.get_by_idempotency_key(record.idempotency_key)
        if existing is not None:
            return False, existing
        self._state.records[record.id] = record
        if self._state.simulate_idempotency_race:
            return False, record
        return True, record

    async def increment_suppressed_count(self, notification_id: str, delta: int = 1) -> None:
        _ = (notification_id, delta)

    async def list_inbox(
        self,
        *,
        user_subject: str,
        user_audiences: Sequence[str],
        severity: NotificationSeverity | None = None,
        category: AlertCategory | None = None,
        unread_only: bool = False,
        search: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationInboxItem, ...], int]:
        _ = (user_subject, user_audiences, severity, category, unread_only, search)
        items = tuple(
            NotificationInboxItem(rec, rec.id in self._state.read_ids, None, None, None)
            for rec in self._state.records.values()
        )
        return items[offset : offset + limit], len(items)

    async def get_inbox_item(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
    ) -> NotificationInboxItem | None:
        _ = (user_subject, user_audiences)
        rec = self._state.records.get(notification_id)
        if rec is None:
            return None
        return NotificationInboxItem(rec, rec.id in self._state.read_ids, None, None, None)

    async def count_unread(self, *, user_subject: str, user_audiences: Sequence[str]) -> int:
        _ = (user_subject, user_audiences)
        return sum(1 for nid in self._state.records if nid not in self._state.read_ids)

    async def mark_read(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        read_at: datetime,
    ) -> bool:
        _ = (user_subject, user_audiences, read_at)
        if notification_id not in self._state.records:
            return False
        self._state.read_ids.add(notification_id)
        return True

    async def mark_all_read(
        self, *, user_subject: str, user_audiences: Sequence[str], read_at: datetime
    ) -> int:
        _ = (user_subject, user_audiences, read_at)
        before = len(self._state.read_ids)
        self._state.read_ids.update(self._state.records.keys())
        return len(self._state.read_ids) - before

    async def acknowledge(
        self,
        *,
        notification_id: str,
        user_subject: str,
        user_audiences: Sequence[str],
        acknowledged_at: datetime,
    ) -> bool:
        _ = (user_subject, user_audiences, acknowledged_at)
        if notification_id not in self._state.records:
            return False
        self._state.acked_ids.add(notification_id)
        return True

    async def delete_expired_batch(self, *, cutoff: datetime, limit: int) -> int:
        expired = [nid for nid, r in self._state.records.items() if r.created_at < cutoff][:limit]
        for nid in expired:
            del self._state.records[nid]
        return len(expired)


class _DeliveryRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def get_by_id(self, delivery_id: str) -> NotificationDelivery | None:
        return self._state.deliveries.get(delivery_id)

    async def insert(self, delivery: NotificationDelivery) -> NotificationDelivery:
        self._state.deliveries[delivery.id] = delivery
        return delivery

    async def list_deliveries(
        self,
        *,
        status: DeliveryStatus | None = None,
        channel: NotificationChannel | None = None,
        notification_id: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[tuple[NotificationDelivery, ...], int]:
        items = [
            d
            for d in self._state.deliveries.values()
            if (status is None or d.status is status)
            and (channel is None or d.channel is channel)
            and (notification_id is None or d.notification_id == notification_id)
        ]
        return tuple(items[offset : offset + limit]), len(items)

    async def record_attempt_result(
        self,
        *,
        delivery_id: str,
        status: DeliveryStatus,
        http_status: int | None,
        error_code: str | None,
        error_message: str | None,
        external_message_id: str | None,
        attempted_at: datetime,
    ) -> NotificationDelivery | None:
        cur = self._state.deliveries.get(delivery_id)
        if cur is None:
            return None
        delivered_at = attempted_at if status is DeliveryStatus.DELIVERED else cur.delivered_at
        updated = replace(
            cur,
            status=status,
            attempt_count=cur.attempt_count + 1,
            http_status=http_status,
            error_code=error_code,
            error_message=error_message,
            external_message_id=external_message_id,
            last_attempt_at=attempted_at,
            delivered_at=delivered_at,
        )
        self._state.deliveries[delivery_id] = updated
        return updated


class _PrefRepo:
    def __init__(self, state: MemoryNotificationState) -> None:
        self._state = state

    async def list_for_user(self, user_subject: str) -> tuple[UserNotificationPreference, ...]:
        return tuple(p for p in self._state.preferences.values() if p.user_subject == user_subject)

    async def get_preference(
        self, *, user_subject: str, event_type: str, channel: NotificationChannel
    ) -> UserNotificationPreference | None:
        return self._state.preferences.get((user_subject, event_type, channel))

    async def upsert(self, preference: UserNotificationPreference) -> UserNotificationPreference:
        self._state.preferences[
            (preference.user_subject, preference.event_type, preference.channel)
        ] = preference
        return preference


class MemoryNotificationUow:
    """In-memory NotificationUnitOfWorkPort for fast zero-mock unit tests."""

    def __init__(self, state: MemoryNotificationState) -> None:
        self.routes = _RouteRepo(state)
        self.templates = _TemplateRepo(state)
        self.cooldowns = _CooldownRepo(state)
        self.records = _RecordRepo(state)
        self.deliveries = _DeliveryRepo(state)
        self.preferences = _PrefRepo(state)

    async def __aenter__(self) -> MemoryNotificationUow:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc, tb)

    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None


__all__ = ["MemoryNotificationState", "MemoryNotificationUow", "make_delivery", "make_record"]
