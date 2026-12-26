"""SQLAlchemy 2.0 ORM model for the generic Platform Operational Calendar table."""

from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import Boolean, CheckConstraint, Date, DateTime, Index, String, text
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now


class OperationalCalendarEventRecord(Base):
    """Industry-agnostic public holiday, observance, moratorium, or operational blackout date."""

    __tablename__ = "operational_calendar_events"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('PUBLIC_HOLIDAY', 'OBSERVANCE', 'EMERGENCY_MORATORIUM', 'OPERATIONAL_BLACKOUT')",
            name="ck_operational_calendar_events_kind",
        ),
        CheckConstraint("btrim(name) <> ''", name="ck_operational_calendar_events_name_non_blank"),
        Index("ix_operational_calendar_events_date_active", "event_date", "is_active"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    event_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(160), nullable=False)
    scope_key: Mapped[str | None] = mapped_column(String(128), index=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, default=utc_now, server_default=text("now()")
    )


__all__ = ["OperationalCalendarEventRecord"]
