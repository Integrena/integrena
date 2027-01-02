"""SQLAlchemy 2.0 ORM model for delivery_ledger."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from database.base import Base, utc_now
from database.constants import MAX_INLINE_JSONB_BYTES
from seedwork import JsonDict


class DeliveryLedgerRecord(Base):
    """Two-phase idempotent outbound delivery receipt ledger with IN_FLIGHT lease tracking."""

    __tablename__ = "delivery_ledger"
    __table_args__ = (
        CheckConstraint(
            "status IN ('IN_FLIGHT', 'DELIVERED', 'RETRYING', 'FAILED')",
            name="ck_delivery_ledger_status",
        ),
        CheckConstraint(
            "transport IN ('KAFKA', 'OBJECT_CLAIM_CHECK', 'SOAP', 'REST', 'SFTP')",
            name="ck_delivery_ledger_transport",
        ),
        CheckConstraint(
            "(entity_type IS NULL AND entity_id IS NULL) "
            "OR (btrim(entity_type) <> '' AND btrim(entity_id) <> '')",
            name="ck_delivery_ledger_entity_pair",
        ),
        CheckConstraint("record_count >= 0", name="ck_delivery_ledger_record_count"),
        CheckConstraint("attempt_count >= 1", name="ck_delivery_ledger_attempt_count"),
        CheckConstraint(
            "http_status_code IS NULL OR (http_status_code >= 100 AND http_status_code <= 599)",
            name="ck_delivery_ledger_http_status",
        ),
        CheckConstraint(
            "request_payload_json IS NOT NULL OR outbound_payload_uri IS NOT NULL OR payload_hot_ref IS NOT NULL",
            name="ck_delivery_ledger_payload_ref",
        ),
        CheckConstraint(
            "(outbound_byte_offset IS NULL AND outbound_byte_length IS NULL) "
            "OR (outbound_payload_uri IS NOT NULL AND outbound_byte_offset >= 0 AND outbound_byte_length > 0)",
            name="ck_delivery_ledger_outbound_range",
        ),
        CheckConstraint(
            f"request_payload_json IS NULL OR pg_column_size(request_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
            name="ck_delivery_ledger_req_jsonb_size",
        ),
        CheckConstraint(
            f"response_payload_json IS NULL OR pg_column_size(response_payload_json) <= {MAX_INLINE_JSONB_BYTES}",
            name="ck_delivery_ledger_resp_jsonb_size",
        ),
        CheckConstraint(
            "(status = 'IN_FLIGHT' AND lease_expires_at_utc IS NOT NULL) "
            "OR (status <> 'IN_FLIGHT' AND lease_expires_at_utc IS NULL)",
            name="ck_delivery_ledger_lease",
        ),
        CheckConstraint(
            "(status = 'DELIVERED' AND delivered_at_utc IS NOT NULL) "
            "OR (status <> 'DELIVERED' AND delivered_at_utc IS NULL)",
            name="ck_delivery_ledger_completion",
        ),
        Index(
            "ix_delivery_ledger_entity",
            "entity_type",
            "entity_id",
            "created_at_utc",
        ),
        Index("ix_delivery_ledger_entity_id", "entity_id"),
        Index(
            "ix_delivery_ledger_inflight_lease",
            "lease_expires_at_utc",
            postgresql_where=text("status = 'IN_FLIGHT'"),
        ),
        Index(
            "ix_delivery_ledger_created_at_id",
            text("created_at_utc DESC"),
            text("id DESC"),
        ),
        Index(
            "ix_delivery_ledger_request_payload_gin",
            "request_payload_json",
            postgresql_using="gin",
            postgresql_ops={"request_payload_json": "jsonb_path_ops"},
            postgresql_where=text("request_payload_json IS NOT NULL"),
        ),
        Index(
            "ix_delivery_ledger_hot_pending",
            "payload_hot_ref",
            postgresql_where=text("payload_hot_ref IS NOT NULL AND outbound_payload_uri IS NULL"),
        ),
        Index(
            "ix_delivery_ledger_status_created",
            "status",
            "created_at_utc",
        ),
        UniqueConstraint("idempotency_key", name="uq_delivery_ledger_idempotency_key"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(256), nullable=False)
    target_system: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    transport: Mapped[str] = mapped_column(String(32), nullable=False)
    entity_type: Mapped[str | None] = mapped_column(String(32))
    entity_id: Mapped[str | None] = mapped_column(String(128))
    contains_pii: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    trace_id: Mapped[str | None] = mapped_column(String(128), index=True)
    correlation_id: Mapped[str | None] = mapped_column(String(128), index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    attempt_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    lease_expires_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    http_status_code: Mapped[int | None] = mapped_column(Integer)
    external_ack_id: Mapped[str | None] = mapped_column(String(256), index=True)
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    request_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    response_payload_json: Mapped[JsonDict | None] = mapped_column(JSONB)
    outbound_payload_uri: Mapped[str | None] = mapped_column(String(1024))
    outbound_byte_offset: Mapped[int | None] = mapped_column(BigInteger)
    outbound_byte_length: Mapped[int | None] = mapped_column(Integer)
    outbound_codec: Mapped[str | None] = mapped_column(String(16))
    outbound_frame_sha256: Mapped[str | None] = mapped_column(String(64))
    payload_hot_ref: Mapped[str | None] = mapped_column(String(512))
    error_code: Mapped[str | None] = mapped_column(String(64))
    error_detail: Mapped[str | None] = mapped_column(Text)
    record_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    created_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
        index=True,
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        server_default=text("now()"),
    )
    delivered_at_utc: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
