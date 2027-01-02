"""SQLAlchemy 2.0 ORM model for the generic Platform Workflow Correlation table."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class WorkflowCorrelationRecord(Base):
    """Industry-agnostic mapping of callback correlation keys to Temporal workflows."""

    __tablename__ = "platform_workflow_correlations"
    __table_args__ = (
        CheckConstraint("btrim(module_name) <> ''", name="ck_pwc_module_non_blank"),
        CheckConstraint("btrim(correlation_key) <> ''", name="ck_pwc_corr_key_non_blank"),
        CheckConstraint("btrim(workflow_id) <> ''", name="ck_pwc_workflow_id_non_blank"),
        CheckConstraint("btrim(workflow_type) <> ''", name="ck_pwc_workflow_type_non_blank"),
        CheckConstraint("btrim(signal_name) <> ''", name="ck_pwc_signal_name_non_blank"),
        CheckConstraint("late_signal_count >= 0", name="ck_pwc_late_signal_count_non_neg"),
        UniqueConstraint("module_name", "correlation_key", name="uq_pwc_module_corr_key"),
        Index("ix_pwc_secondary_key", "secondary_key"),
        Index("ix_pwc_group_key_active", "group_key", "is_terminal"),
        Index("ix_pwc_workflow_id", "workflow_id"),
        Index("ix_pwc_expires_at", "expires_at_utc"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    module_name: Mapped[str] = mapped_column(String(64), nullable=False)
    correlation_key: Mapped[str] = mapped_column(String(256), nullable=False)
    secondary_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    group_key: Mapped[str | None] = mapped_column(String(256), nullable=True)
    connection_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    vendor: Mapped[str | None] = mapped_column(String(64), nullable=True)
    workflow_id: Mapped[str] = mapped_column(String(256), nullable=False)
    workflow_type: Mapped[str] = mapped_column(String(160), nullable=False)
    signal_name: Mapped[str] = mapped_column(String(128), nullable=False)
    is_terminal: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    expires_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    late_signal_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    last_late_signal_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_late_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB, nullable=True)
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


__all__ = ["WorkflowCorrelationRecord"]
