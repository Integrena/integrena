"""SQLAlchemy 2.0 ORM model for the generic Platform Connected Workflow Links table."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import CheckConstraint, DateTime, Index, String, desc, text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now

_LINK_KINDS_SQL = (
    "link_kind IN ('ASYNC_RESPONSE', 'CHILD_WORKFLOW', 'CONTINUATION', "
    "'EXPIRY_SWEEP', 'LATE_RESPONSE_SUPPRESSED', 'REPLAY')"
)
_LINK_STATUSES_SQL = (
    "status IN ('WAITING', 'RUNNING', 'COMPLETED', 'FAILED', 'EXPIRED', 'CANCELLED', "
    "'LATE_SUPPRESSED')"
)


class WorkflowLinkRecord(Base):
    """Industry-agnostic run-to-run tree and async callback correlation row."""

    __tablename__ = "platform_workflow_links"
    __table_args__ = (
        CheckConstraint("btrim(module_name) <> ''", name="ck_pwl_module_non_blank"),
        CheckConstraint("btrim(root_workflow_id) <> ''", name="ck_pwl_root_wf_non_blank"),
        CheckConstraint("btrim(parent_workflow_id) <> ''", name="ck_pwl_parent_wf_non_blank"),
        CheckConstraint("btrim(parent_workflow_type) <> ''", name="ck_pwl_parent_type_non_blank"),
        CheckConstraint("btrim(correlation_key) <> ''", name="ck_pwl_corr_key_non_blank"),
        CheckConstraint(_LINK_KINDS_SQL, name="ck_pwl_link_kind_valid"),
        CheckConstraint(_LINK_STATUSES_SQL, name="ck_pwl_status_valid"),
        Index(
            "uq_pwl_active_corr_key",
            "module_name",
            "correlation_key",
            unique=True,
            postgresql_where=text("link_kind NOT IN ('LATE_RESPONSE_SUPPRESSED', 'REPLAY')"),
        ),
        Index("ix_pwl_corr_key", "correlation_key"),
        Index(
            "ix_pwl_secondary_key",
            "secondary_key",
            "module_name",
            postgresql_where=text("secondary_key IS NOT NULL"),
        ),
        Index(
            "ix_pwl_item_label",
            "item_label",
            postgresql_where=text("item_label IS NOT NULL"),
        ),
        Index(
            "ix_pwl_parent_created",
            "parent_workflow_id",
            desc("created_at_utc"),
            desc("id"),
        ),
        Index(
            "ix_pwl_parent_status_created",
            "parent_workflow_id",
            "status",
            desc("created_at_utc"),
            desc("id"),
        ),
        Index(
            "ix_pwl_child_wf",
            "child_workflow_id",
            desc("created_at_utc"),
            desc("id"),
            postgresql_where=text("child_workflow_id IS NOT NULL"),
        ),
        Index(
            "ix_pwl_root_trace",
            "root_trace_id",
            postgresql_where=text("root_trace_id IS NOT NULL"),
        ),
        Index(
            "ix_pwl_child_trace",
            "child_trace_id",
            postgresql_where=text("child_trace_id IS NOT NULL"),
        ),
        Index(
            "ix_pwl_waiting_expiry",
            "module_name",
            "expires_at_utc",
            "id",
            postgresql_where=text("status = 'WAITING' AND expires_at_utc IS NOT NULL"),
        ),
        Index(
            "ix_pwl_waiting_parent_type",
            "parent_workflow_type",
            postgresql_where=text("status = 'WAITING'"),
        ),
        Index(
            "ix_pwl_terminal_created_at",
            "created_at_utc",
            postgresql_where=text("status NOT IN ('WAITING', 'RUNNING')"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    module_name: Mapped[str] = mapped_column(String(64), nullable=False)
    root_workflow_id: Mapped[str] = mapped_column(String(256), nullable=False)
    parent_workflow_id: Mapped[str] = mapped_column(String(256), nullable=False)
    parent_workflow_type: Mapped[str] = mapped_column(String(160), nullable=False)
    child_workflow_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    child_workflow_type: Mapped[str | None] = mapped_column(String(160), nullable=True)
    link_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    correlation_key: Mapped[str] = mapped_column(String(256), nullable=False)
    secondary_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    item_label: Mapped[str | None] = mapped_column(String(160), nullable=True)
    waiting_on_label: Mapped[str | None] = mapped_column(String(128), nullable=True)
    root_trace_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    child_trace_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    connection_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    vendor: Mapped[str | None] = mapped_column(String(64), nullable=True)
    expires_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    linked_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    completed_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


__all__ = ["WorkflowLinkRecord"]
