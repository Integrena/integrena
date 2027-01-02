"""Pure domain models and typed enums for industry-agnostic Connected Workflow Links."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from seedwork import generate_id, normalize_optional_utc, utc_now

WORKFLOW_LINK_ID_PREFIX = "ig_wfl"


def _clean_text(value: str | None, *, field_name: str, max_len: int, required: bool) -> str | None:
    cleaned = value.strip() if value is not None else ""
    if not cleaned:
        if required:
            raise ValueError(f"{field_name} must be non-blank.")
        return None
    if len(cleaned) > max_len:
        raise ValueError(f"{field_name} exceeds maximum length of {max_len} characters.")
    return cleaned


def _require_non_blank(value: str, *, field_name: str, max_len: int) -> str:
    cleaned = _clean_text(value, field_name=field_name, max_len=max_len, required=True)
    if cleaned is None:
        raise ValueError(f"{field_name} must be non-blank.")
    return cleaned


def _optional_clean(value: str | None, *, field_name: str, max_len: int) -> str | None:
    return _clean_text(value, field_name=field_name, max_len=max_len, required=False)


def _normalize_utc(value: datetime, *, field_name: str) -> datetime:
    res = normalize_optional_utc(value, field_name=field_name)
    if res.is_err:
        raise ValueError(res.unwrap_err().message)
    return res.unwrap()


class WorkflowLinkKind(StrEnum):
    """Causal relationship linking a parent workflow run to a downstream run."""

    ASYNC_RESPONSE = "ASYNC_RESPONSE"
    CHILD_WORKFLOW = "CHILD_WORKFLOW"
    CONTINUATION = "CONTINUATION"
    EXPIRY_SWEEP = "EXPIRY_SWEEP"
    LATE_RESPONSE_SUPPRESSED = "LATE_RESPONSE_SUPPRESSED"
    REPLAY = "REPLAY"


class WorkflowLinkStatus(StrEnum):
    """Lifecycle status of a connected workflow link node in the run tree."""

    WAITING = "WAITING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    CANCELLED = "CANCELLED"
    LATE_SUPPRESSED = "LATE_SUPPRESSED"


TERMINAL_WORKFLOW_LINK_STATUSES: frozenset[WorkflowLinkStatus] = frozenset(
    {
        WorkflowLinkStatus.COMPLETED,
        WorkflowLinkStatus.FAILED,
        WorkflowLinkStatus.EXPIRED,
        WorkflowLinkStatus.CANCELLED,
        WorkflowLinkStatus.LATE_SUPPRESSED,
    }
)


class WorkflowLinkBindStatus(StrEnum):
    """Five-way atomic binding outcome for inbound async callback correlation."""

    BOUND = "BOUND"
    RESUMED_SELF = "RESUMED_SELF"
    DUPLICATE_RESPONSE = "DUPLICATE_RESPONSE"
    ALREADY_EXPIRED = "ALREADY_EXPIRED"
    NOT_FOUND = "NOT_FOUND"


@dataclass(frozen=True, slots=True)
class WorkflowLinkBatchBindRequest:
    """Single item in a zero-N+1 bulk async callback correlation bind request."""

    correlation_key: str
    child_workflow_id: str
    child_workflow_type: str | None = None
    child_trace_id: str | None = None
    connection_id: str | None = None
    vendor: str | None = None


@dataclass(frozen=True, slots=True)
class WorkflowLink:
    """Immutable run-to-run link and external async correlation record."""

    id: str
    module_name: str
    root_workflow_id: str
    parent_workflow_id: str
    parent_workflow_type: str
    link_kind: WorkflowLinkKind
    status: WorkflowLinkStatus
    correlation_key: str
    created_at_utc: datetime
    updated_at_utc: datetime
    child_workflow_id: str | None = None
    child_workflow_type: str | None = None
    secondary_key: str | None = None
    item_label: str | None = None
    waiting_on_label: str | None = None
    root_trace_id: str | None = None
    child_trace_id: str | None = None
    connection_id: str | None = None
    vendor: str | None = None
    expires_at_utc: datetime | None = None
    linked_at_utc: datetime | None = None
    completed_at_utc: datetime | None = None

    def __post_init__(self) -> None:
        clean_id = _require_non_blank(self.id, field_name="id", max_len=64)
        clean_mod = _require_non_blank(
            self.module_name.lower(), field_name="module_name", max_len=64
        )
        clean_root = _require_non_blank(
            self.root_workflow_id, field_name="root_workflow_id", max_len=256
        )
        clean_parent = _require_non_blank(
            self.parent_workflow_id, field_name="parent_workflow_id", max_len=256
        )
        clean_parent_type = _require_non_blank(
            self.parent_workflow_type, field_name="parent_workflow_type", max_len=160
        )
        clean_key = _require_non_blank(
            self.correlation_key, field_name="correlation_key", max_len=256
        )
        clean_child = _optional_clean(
            self.child_workflow_id, field_name="child_workflow_id", max_len=256
        )
        clean_child_type = _optional_clean(
            self.child_workflow_type, field_name="child_workflow_type", max_len=160
        )
        clean_sec = _optional_clean(self.secondary_key, field_name="secondary_key", max_len=256)
        clean_item = _optional_clean(self.item_label, field_name="item_label", max_len=160)
        clean_wait = _optional_clean(
            self.waiting_on_label, field_name="waiting_on_label", max_len=128
        )
        clean_root_trace = _optional_clean(
            self.root_trace_id, field_name="root_trace_id", max_len=64
        )
        clean_child_trace = _optional_clean(
            self.child_trace_id, field_name="child_trace_id", max_len=64
        )
        clean_conn = _optional_clean(self.connection_id, field_name="connection_id", max_len=64)
        clean_vendor = _optional_clean(
            self.vendor.lower() if self.vendor is not None else None,
            field_name="vendor",
            max_len=64,
        )
        norm_created = _normalize_utc(self.created_at_utc, field_name="created_at_utc")
        norm_updated = _normalize_utc(self.updated_at_utc, field_name="updated_at_utc")
        norm_expires = (
            _normalize_utc(self.expires_at_utc, field_name="expires_at_utc")
            if self.expires_at_utc is not None
            else None
        )
        norm_linked = (
            _normalize_utc(self.linked_at_utc, field_name="linked_at_utc")
            if self.linked_at_utc is not None
            else None
        )
        norm_completed = (
            _normalize_utc(self.completed_at_utc, field_name="completed_at_utc")
            if self.completed_at_utc is not None
            else None
        )

        if (
            self.link_kind is WorkflowLinkKind.LATE_RESPONSE_SUPPRESSED
            and self.status is not WorkflowLinkStatus.LATE_SUPPRESSED
        ):
            raise ValueError(
                "LATE_RESPONSE_SUPPRESSED links must have status WorkflowLinkStatus.LATE_SUPPRESSED."
            )
        if (
            self.status in (WorkflowLinkStatus.RUNNING, WorkflowLinkStatus.LATE_SUPPRESSED)
            and clean_child is None
        ):
            raise ValueError(
                f"WorkflowLink with status '{self.status.value}' requires child_workflow_id."
            )

        object.__setattr__(self, "id", clean_id)
        object.__setattr__(self, "module_name", clean_mod)
        object.__setattr__(self, "root_workflow_id", clean_root)
        object.__setattr__(self, "parent_workflow_id", clean_parent)
        object.__setattr__(self, "parent_workflow_type", clean_parent_type)
        object.__setattr__(self, "correlation_key", clean_key)
        object.__setattr__(self, "child_workflow_id", clean_child)
        object.__setattr__(self, "child_workflow_type", clean_child_type)
        object.__setattr__(self, "secondary_key", clean_sec)
        object.__setattr__(self, "item_label", clean_item)
        object.__setattr__(self, "waiting_on_label", clean_wait)
        object.__setattr__(self, "root_trace_id", clean_root_trace)
        object.__setattr__(self, "child_trace_id", clean_child_trace)
        object.__setattr__(self, "connection_id", clean_conn)
        object.__setattr__(self, "vendor", clean_vendor)
        object.__setattr__(self, "created_at_utc", norm_created)
        object.__setattr__(self, "updated_at_utc", norm_updated)
        object.__setattr__(self, "expires_at_utc", norm_expires)
        object.__setattr__(self, "linked_at_utc", norm_linked)
        object.__setattr__(self, "completed_at_utc", norm_completed)

    @property
    def is_terminal(self) -> bool:
        return self.status in TERMINAL_WORKFLOW_LINK_STATUSES

    def matches_scope(
        self,
        *,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> bool:
        """Fail-closed ownership check preventing cross-connection or cross-vendor hijacking."""
        if connection_id is not None:
            clean_conn = connection_id.strip()
            if not clean_conn or self.connection_id != clean_conn:
                return False
        if vendor is not None:
            clean_vendor = vendor.strip().lower()
            if not clean_vendor or self.vendor != clean_vendor:
                return False
        return True

    @classmethod
    def create(
        cls,
        *,
        module_name: str,
        parent_workflow_id: str,
        parent_workflow_type: str,
        correlation_key: str,
        link_kind: WorkflowLinkKind = WorkflowLinkKind.ASYNC_RESPONSE,
        status: WorkflowLinkStatus = WorkflowLinkStatus.WAITING,
        root_workflow_id: str | None = None,
        child_workflow_id: str | None = None,
        child_workflow_type: str | None = None,
        secondary_key: str | None = None,
        item_label: str | None = None,
        waiting_on_label: str | None = None,
        root_trace_id: str | None = None,
        child_trace_id: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        expires_at_utc: datetime | None = None,
        link_id: str | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> WorkflowLink:
        now = _normalize_utc(clock(), field_name="clock")
        has_child = bool(child_workflow_id and child_workflow_id.strip())
        linked_at = now if has_child else None
        completed_at = now if status in TERMINAL_WORKFLOW_LINK_STATUSES else None
        return cls(
            id=link_id or generate_id(WORKFLOW_LINK_ID_PREFIX),
            module_name=module_name,
            root_workflow_id=root_workflow_id or parent_workflow_id,
            parent_workflow_id=parent_workflow_id,
            parent_workflow_type=parent_workflow_type,
            child_workflow_id=child_workflow_id,
            child_workflow_type=child_workflow_type,
            link_kind=link_kind,
            status=status,
            correlation_key=correlation_key,
            secondary_key=secondary_key,
            item_label=item_label,
            waiting_on_label=waiting_on_label,
            root_trace_id=root_trace_id,
            child_trace_id=child_trace_id,
            connection_id=connection_id,
            vendor=vendor,
            expires_at_utc=expires_at_utc,
            linked_at_utc=linked_at,
            completed_at_utc=completed_at,
            created_at_utc=now,
            updated_at_utc=now,
        )


@dataclass(frozen=True, slots=True)
class WorkflowLinkBindOutcome:
    """Atomic callback correlation bind outcome returned by WorkflowLinkRepositoryPort."""

    status: WorkflowLinkBindStatus
    link: WorkflowLink | None = None

    def __post_init__(self) -> None:
        if self.status is not WorkflowLinkBindStatus.NOT_FOUND and self.link is None:
            raise ValueError(f"Bind outcome '{self.status.value}' requires a WorkflowLink")


@dataclass(frozen=True, slots=True)
class WorkflowLinkStatusCounts:
    """Aggregated child-link counts per status for a parent workflow run."""

    waiting: int = 0
    running: int = 0
    completed: int = 0
    failed: int = 0
    expired: int = 0
    cancelled: int = 0
    late_suppressed: int = 0

    @property
    def total(self) -> int:
        return (
            self.waiting
            + self.running
            + self.completed
            + self.failed
            + self.expired
            + self.cancelled
            + self.late_suppressed
        )


@dataclass(frozen=True, slots=True)
class WorkflowRunLinkTree:
    """Paginated run-tree projection showing parent link, status rollup, and child links."""

    workflow_id: str
    parent_link: WorkflowLink | None
    counts: WorkflowLinkStatusCounts
    items: tuple[WorkflowLink, ...]
    next_cursor: str | None = None


__all__ = [
    "TERMINAL_WORKFLOW_LINK_STATUSES",
    "WORKFLOW_LINK_ID_PREFIX",
    "WorkflowLink",
    "WorkflowLinkBindOutcome",
    "WorkflowLinkBindStatus",
    "WorkflowLinkKind",
    "WorkflowLinkStatus",
    "WorkflowLinkStatusCounts",
    "WorkflowRunLinkTree",
]
