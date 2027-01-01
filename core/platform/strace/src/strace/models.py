"""SQLAlchemy 2.0 ORM model for the partitioned distributed trace_events ledger."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import DateTime, Index, String, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from seedwork import JsonDict


class TraceEventRecord(Base):
    """Range-partitioned distributed business trace ledger table for <2s support lineage."""

    __tablename__ = "trace_events"
    __table_args__ = (
        Index("ix_trace_events_id", "id"),
        Index("ix_trace_events_event_type_created", "event_type", "created_at_utc"),
        {"postgresql_partition_by": "RANGE (created_at_utc)"},
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    trace_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    parent_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    original_trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(255), index=True)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    actor: Mapped[str] = mapped_column(
        String(255), nullable=False, default="SYSTEM", server_default="SYSTEM"
    )
    metadata_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        primary_key=True,
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )


class TraceRecordLinkRecord(Base):
    """Industry-agnostic association linking each execution trace_id to records touched in that run."""

    __tablename__ = "trace_record_links"
    __table_args__ = (
        UniqueConstraint(
            "trace_id",
            "entity_key",
            "record_id",
            name="uq_trace_record_links_trace_entity_record",
        ),
        Index(
            "ix_trace_record_links_trace_created",
            "trace_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_trace_record_links_entity_record_created",
            "entity_key",
            "record_id",
            text("created_at_utc DESC"),
        ),
    )

    id: Mapped[str] = mapped_column(String(128), primary_key=True)
    trace_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    entity_key: Mapped[str] = mapped_column(String(64), nullable=False)
    record_id: Mapped[str] = mapped_column(String(128), nullable=False)
    display_key: Mapped[str] = mapped_column(String(255), nullable=False)
    secondary_key: Mapped[str | None] = mapped_column(String(255))
    summary: Mapped[str | None] = mapped_column(String(512))
    status: Mapped[str | None] = mapped_column(String(64))
    delivery_status: Mapped[str | None] = mapped_column(String(64))
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )
