"""Shared SQLAlchemy 2.0 DeclarativeBase root for domain and platform ORM tables."""

from __future__ import annotations

from sqlalchemy.orm import DeclarativeBase

from seedwork import utc_now


class Base(DeclarativeBase):
    """Single SQLAlchemy metadata root shared across all deployment cell ORM tables."""


__all__ = ["Base", "utc_now"]
