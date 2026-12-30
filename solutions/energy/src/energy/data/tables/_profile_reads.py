"""SQLAlchemy 2.0 ORM tables for HES On-Demand Profile Read control-plane state (zero tenant_id)."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import Mapped, mapped_column

import connections.models  # noqa: F401  # Registers connections on Base.metadata for FK
from database.base import Base, utc_now


class ProfileReadBatchRecord(Base):
    """Control-plane batch table for accepted bulk HES On-Demand Profile Read requests."""

    __tablename__ = "profile_read_batches"
    __table_args__ = (
        UniqueConstraint("source_system", "request_id", name="uq_profile_read_batches_source_req"),
        CheckConstraint(
            "profile_name IN ('INSTANTANEOUS_PROFILE', 'DAILY_LOAD_PROFILE', "
            "'DELTA_LOAD_PROFILE', 'BILLING_PROFILE')",
            name="ck_prb_profile_name",
        ),
        CheckConstraint("command_to IN ('Meter', 'HESDB')", name="ck_prb_command_to"),
        CheckConstraint(
            "priority IN ('LOW', 'NORMAL', 'HIGH', 'CRITICAL')",
            name="ck_prb_priority",
        ),
        CheckConstraint(
            "status IN ('RECEIVED', 'PROCESSING', 'AWAITING_HES_DATA', "
            "'COMPLETED', 'PARTIAL', 'FAILED', 'EXPIRED')",
            name="ck_prb_status",
        ),
        CheckConstraint("total_devices >= 1", name="ck_prb_total_devices_pos"),
        CheckConstraint("retry_interval_seconds >= 1", name="ck_prb_retry_interval_pos"),
        CheckConstraint(
            "retry_count_limit IS NULL OR retry_count_limit >= 0",
            name="ck_prb_retry_count_non_neg",
        ),
        Index("ix_prb_status_created", "status", text("created_at_utc DESC")),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    source_system: Mapped[str] = mapped_column(String(64), nullable=False)
    request_id: Mapped[str] = mapped_column(String(128), nullable=False)
    request_fingerprint_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    key_reference: Mapped[str | None] = mapped_column(String(128), nullable=True)
    profile_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    profile_obis: Mapped[str] = mapped_column(String(32), nullable=False)
    command_to: Mapped[str] = mapped_column(String(16), nullable=False)
    priority: Mapped[str] = mapped_column(String(16), nullable=False, default="NORMAL")
    start_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    end_date_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    expiry_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    retry_count_limit: Mapped[int | None] = mapped_column(Integer, nullable=True)
    retry_interval_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=900)
    total_devices: Mapped[int] = mapped_column(Integer, nullable=False)
    succeeded_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    partial_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    no_data_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    failed_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    expired_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="RECEIVED")
    temporal_workflow_id: Mapped[str] = mapped_column(String(160), nullable=False, index=True)
    trace_id: Mapped[str | None] = mapped_column(String(128), nullable=True, index=True)
    raw_event_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    ack_timestamp_utc: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class ProfileReadCommandRecord(Base):
    """Per-device profile read command tracking row (zero meter reading values stored)."""

    __tablename__ = "profile_read_commands"
    __table_args__ = (
        UniqueConstraint("batch_id", "tracking_id", name="uq_prc_batch_tracking"),
        CheckConstraint(
            "status IN ('PENDING', 'DISPATCHING', 'RETRY_SCHEDULED', 'AWAITING_HES_DATA', "
            "'SUCCESS', 'PARTIAL_SUCCESS', 'NO_DATA', 'FAILED', 'EXPIRED')",
            name="ck_prc_status",
        ),
        CheckConstraint("attempts_used >= 0", name="ck_prc_attempts_non_neg"),
        CheckConstraint("records_published >= 0", name="ck_prc_records_non_neg"),
        Index(
            "ix_prc_due_chunk",
            "batch_id",
            "next_attempt_at_utc",
            "id",
            postgresql_where=text("next_attempt_at_utc IS NOT NULL"),
        ),
        Index(
            "ix_prc_stale_lease",
            "batch_id",
            "dispatch_lease_expires_at_utc",
            postgresql_where=text("status = 'DISPATCHING'"),
        ),
        Index(
            "uq_prc_vendor_hes_job_id",
            "hes_vendor",
            "hes_job_id",
            unique=True,
            postgresql_where=text("hes_job_id IS NOT NULL"),
        ),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    batch_id: Mapped[str] = mapped_column(
        String(64),
        ForeignKey("profile_read_batches.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    device_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    tracking_id: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="PENDING", index=True)
    attempts_used: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    next_attempt_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    dispatch_lease_expires_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    hes_vendor: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    hes_connection_id: Mapped[str | None] = mapped_column(
        String(64), ForeignKey("connections.id", ondelete="SET NULL"), nullable=True
    )
    hes_job_id: Mapped[str | None] = mapped_column(String(160), nullable=True)
    bronze_uri: Mapped[str | None] = mapped_column(String(512), nullable=True)
    delivery_ledger_id: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)
    status_delivery_ledger_id: Mapped[str | None] = mapped_column(
        String(64), nullable=True, index=True
    )
    records_published: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    execution_started_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at_utc: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        onupdate=utc_now,
        server_default=text("now()"),
    )


__all__ = [
    "ProfileReadBatchRecord",
    "ProfileReadCommandRecord",
]
