"""SQLAlchemy 2.0 ORM tables for the PostgreSQL CQRS Workflow & Schedule Index."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, Index, Integer, String, Text, desc, text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base


class WorkflowExecutionIndexRecord(Base):
    """CQRS read-model projection of recent Temporal workflow executions."""

    __tablename__ = "workflow_executions_index"
    __table_args__ = (
        Index(
            "ix_wf_exec_idx_type_start",
            "workflow_type",
            desc("start_time_utc").nulls_last(),
            desc("workflow_id"),
        ),
        Index(
            "ix_wf_exec_idx_type_wfid_start",
            "workflow_type",
            "workflow_id",
            desc("start_time_utc").nulls_last(),
            postgresql_ops={"workflow_id": "varchar_pattern_ops"},
        ),
        Index(
            "ix_wf_exec_idx_retention_synced",
            "synced_at_utc",
            postgresql_where=text("status <> 'RUNNING'"),
        ),
        Index(
            "ix_wf_exec_idx_status_start",
            "status",
            "start_time_utc",
        ),
    )

    workflow_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    run_id: Mapped[str] = mapped_column(String(128), nullable=False)
    workflow_type: Mapped[str] = mapped_column(String(160), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    task_queue: Mapped[str] = mapped_column(String(128), nullable=False)
    start_time_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    close_time_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    execution_duration_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    history_length: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    synced_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    )


class WorkflowScheduleIndexRecord(Base):
    """CQRS read-model projection of Temporal Schedules."""

    __tablename__ = "workflow_schedules_index"
    __table_args__ = (Index("ix_wf_sched_idx_type_paused", "workflow_type", "paused"),)

    schedule_id: Mapped[str] = mapped_column(String(256), primary_key=True)
    workflow_type: Mapped[str] = mapped_column(String(160), nullable=False)
    paused: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    cadence_label: Mapped[str] = mapped_column(String(128), nullable=False, default="")
    next_action_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    recent_action_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    synced_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    )


class WorkflowIndexCheckpointRecord(Base):
    """Atomic PgBouncer-safe leader lease and incremental Visibility sync cursor per namespace."""

    __tablename__ = "workflow_index_checkpoints"

    namespace: Mapped[str] = mapped_column(String(128), primary_key=True)
    leader_id: Mapped[str] = mapped_column(String(160), nullable=False)
    lease_expires_at_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_visibility_cursor_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    )


__all__ = [
    "WorkflowExecutionIndexRecord",
    "WorkflowIndexCheckpointRecord",
    "WorkflowScheduleIndexRecord",
]
