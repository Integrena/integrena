"""Pure domain models for industry-agnostic async workflow callback correlation."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from seedwork import JsonDict, generate_id, normalize_optional_utc


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _require_non_blank(value: str, *, field_name: str, max_len: int) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be non-blank.")
    if len(cleaned) > max_len:
        raise ValueError(f"{field_name} exceeds maximum length of {max_len} characters.")
    return cleaned


def _optional_clean(value: str | None, *, field_name: str, max_len: int) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    if len(cleaned) > max_len:
        raise ValueError(f"{field_name} exceeds maximum length of {max_len} characters.")
    return cleaned


def _normalize_required_utc(value: datetime, *, field_name: str) -> datetime:
    res = normalize_optional_utc(value, field_name=field_name)
    if res.is_err:
        raise ValueError(res.unwrap_err().message)
    return res.unwrap()


def _normalize_optional_utc(value: datetime | None, *, field_name: str) -> datetime | None:
    if value is None:
        return None
    return _normalize_required_utc(value, field_name=field_name)


@dataclass(frozen=True)
class WorkflowCorrelation:
    """Durable mapping between an external callback correlation key and a Temporal workflow."""

    id: str
    module_name: str
    correlation_key: str
    workflow_id: str
    workflow_type: str
    signal_name: str
    created_at_utc: datetime
    updated_at_utc: datetime
    secondary_key: str | None = None
    group_key: str | None = None
    connection_id: str | None = None
    vendor: str | None = None
    is_terminal: bool = False
    expires_at_utc: datetime | None = None
    late_signal_count: int = 0
    last_late_signal_at_utc: datetime | None = None
    last_late_payload_json: JsonDict | None = None

    def __post_init__(self) -> None:
        clean_id = _require_non_blank(self.id, field_name="id", max_len=64)
        clean_mod = _require_non_blank(
            self.module_name.lower(), field_name="module_name", max_len=64
        )
        clean_key = _require_non_blank(
            self.correlation_key, field_name="correlation_key", max_len=256
        )
        clean_wf_id = _require_non_blank(self.workflow_id, field_name="workflow_id", max_len=256)
        clean_wf_type = _require_non_blank(
            self.workflow_type, field_name="workflow_type", max_len=160
        )
        clean_signal = _require_non_blank(self.signal_name, field_name="signal_name", max_len=128)
        clean_sec = _optional_clean(self.secondary_key, field_name="secondary_key", max_len=256)
        clean_group = _optional_clean(self.group_key, field_name="group_key", max_len=256)
        clean_conn = _optional_clean(self.connection_id, field_name="connection_id", max_len=64)
        clean_vendor = _optional_clean(
            self.vendor.lower() if self.vendor is not None else None,
            field_name="vendor",
            max_len=64,
        )
        if isinstance(self.late_signal_count, bool) or self.late_signal_count < 0:
            raise ValueError("late_signal_count must be an integer >= 0.")
        norm_created = _normalize_required_utc(self.created_at_utc, field_name="created_at_utc")
        norm_updated = _normalize_required_utc(self.updated_at_utc, field_name="updated_at_utc")
        norm_expires = _normalize_optional_utc(self.expires_at_utc, field_name="expires_at_utc")
        norm_last_late = _normalize_optional_utc(
            self.last_late_signal_at_utc, field_name="last_late_signal_at_utc"
        )

        object.__setattr__(self, "id", clean_id)
        object.__setattr__(self, "module_name", clean_mod)
        object.__setattr__(self, "correlation_key", clean_key)
        object.__setattr__(self, "workflow_id", clean_wf_id)
        object.__setattr__(self, "workflow_type", clean_wf_type)
        object.__setattr__(self, "signal_name", clean_signal)
        object.__setattr__(self, "secondary_key", clean_sec)
        object.__setattr__(self, "group_key", clean_group)
        object.__setattr__(self, "connection_id", clean_conn)
        object.__setattr__(self, "vendor", clean_vendor)
        object.__setattr__(self, "created_at_utc", norm_created)
        object.__setattr__(self, "updated_at_utc", norm_updated)
        object.__setattr__(self, "expires_at_utc", norm_expires)
        object.__setattr__(self, "last_late_signal_at_utc", norm_last_late)

    @classmethod
    def create(
        cls,
        *,
        module_name: str,
        correlation_key: str,
        workflow_id: str,
        workflow_type: str,
        signal_name: str,
        secondary_key: str | None = None,
        group_key: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        expires_at_utc: datetime | None = None,
        correlation_id: str | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> WorkflowCorrelation:
        """Create a new active ``WorkflowCorrelation`` record using an injectable clock."""
        now = clock().astimezone(UTC)
        return cls(
            id=correlation_id or generate_id("corr"),
            module_name=module_name,
            correlation_key=correlation_key,
            workflow_id=workflow_id,
            workflow_type=workflow_type,
            signal_name=signal_name,
            secondary_key=secondary_key,
            group_key=group_key,
            connection_id=connection_id,
            vendor=vendor,
            is_terminal=False,
            expires_at_utc=expires_at_utc,
            created_at_utc=now,
            updated_at_utc=now,
        )

    def with_secondary_key(
        self,
        secondary_key: str,
        *,
        clock: Callable[[], datetime] = _utc_now,
    ) -> WorkflowCorrelation:
        """Attach an external vendor-assigned correlation identifier."""
        clean_sec = _require_non_blank(secondary_key, field_name="secondary_key", max_len=256)
        return replace(self, secondary_key=clean_sec, updated_at_utc=clock().astimezone(UTC))

    def mark_terminal(self, *, clock: Callable[[], datetime] = _utc_now) -> WorkflowCorrelation:
        """Mark the correlated workflow or command item as terminal."""
        return replace(self, is_terminal=True, updated_at_utc=clock().astimezone(UTC))

    def record_late_signal(
        self,
        payload: JsonDict | None = None,
        *,
        received_at_utc: datetime | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> WorkflowCorrelation:
        """Record an inbound callback that arrived after the correlated item became terminal."""
        now = (
            received_at_utc.astimezone(UTC)
            if received_at_utc is not None
            else clock().astimezone(UTC)
        )
        return replace(
            self,
            late_signal_count=self.late_signal_count + 1,
            last_late_signal_at_utc=now,
            last_late_payload_json=dict(payload) if payload is not None else None,
            updated_at_utc=now,
        )

    def matches_scope(
        self,
        *,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> bool:
        """Check connection/vendor ownership scope (fail-closed when scope is bound)."""
        if connection_id is not None:
            clean_conn = connection_id.strip()
            if clean_conn and self.connection_id != clean_conn:
                return False
        if vendor is not None:
            clean_vendor = vendor.strip().lower()
            if clean_vendor and self.vendor != clean_vendor:
                return False
        return True


__all__ = ["WorkflowCorrelation"]
