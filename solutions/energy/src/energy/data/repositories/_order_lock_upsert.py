"""Shared savepoint lock-upsert and FK error mapping for ServiceOrder & WorkOrder repositories."""

from __future__ import annotations

from collections.abc import Callable

from sqlalchemy import Select
from sqlalchemy.ext.asyncio import AsyncSession

from database.exceptions import DuplicateEntityError, ForeignKeyViolationError
from database.interceptors import intercept_db_errors
from seedwork import ConflictError, DomainError, Result, ValidationError


def entity_conflict_error(*, code: str, entity_label: str, entity_id: str) -> DomainError:
    return ConflictError(
        code=code,
        message=f"{entity_label} id '{entity_id}' conflicts with an existing row.",
        remediation_hint=f"Let {entity_label} factory allocate a fresh canonical ID.",
    )


def invalid_source_event_error(*, source_event_id: str | None, entity_label: str) -> DomainError:
    return ValidationError(
        code="INVALID_SOURCE_EVENT_REFERENCE",
        message=(
            f"Referenced source_event_id '{source_event_id}' does not exist in raw_event_audit."
        ),
        remediation_hint=(
            f"Persist RawEventAudit before referencing source_event_id on {entity_label}."
        ),
    )


def order_fk_error(
    exc: ForeignKeyViolationError,
    *,
    entity_label: str,
    source_event_id: str | None,
    source_connection_id: str | None,
) -> DomainError:
    detail = str(exc).lower()
    if "source_connection" in detail or (
        source_connection_id is not None and source_event_id is None
    ):
        return ValidationError(
            code="INVALID_SOURCE_CONNECTION_REFERENCE",
            message=(
                f"{entity_label} references source_connection_id '{source_connection_id}', "
                "which does not exist in connections."
            ),
            remediation_hint="Ensure the referenced connection exists before persisting the order.",
        )
    return invalid_source_event_error(source_event_id=source_event_id, entity_label=entity_label)


async def fetch_by_pk_mapped[RecordT, DomainT](
    session: AsyncSession,
    model_cls: type[RecordT],
    pk: str,
    mapper: Callable[[RecordT], DomainT],
) -> DomainT | None:
    record = await session.get(model_cls, pk.strip())
    return None if record is None else mapper(record)


async def fetch_one_mapped[RecordT, DomainT](
    session: AsyncSession,
    stmt: Select[RecordT],
    mapper: Callable[[RecordT], DomainT],
) -> DomainT | None:
    record = (await session.execute(stmt)).scalar_one_or_none()
    return None if record is None else mapper(record)


async def upsert_order_by_lock[RecordT, DomainT](
    *,
    session: AsyncSession,
    lock_stmt: Select[RecordT],
    new_record_fn: Callable[[], RecordT],
    validate_fn: Callable[[RecordT], DomainError | None],
    apply_fn: Callable[[RecordT], None],
    mapper: Callable[[RecordT], DomainT],
    entity_label: str,
    entity_id: str,
    source_event_id: str | None,
    source_connection_id: str | None,
    conflict_code: str,
) -> Result[DomainT, DomainError]:
    existing = (await session.execute(lock_stmt)).scalar_one_or_none()
    if existing is not None:
        err = validate_fn(existing)
        if err is not None:
            return Result.fail(err)
        target = existing
    else:
        target = new_record_fn()

    try:
        async with session.begin_nested(), intercept_db_errors():
            if existing is not None:
                apply_fn(target)
            else:
                session.add(target)
            await session.flush()
    except ForeignKeyViolationError as exc:
        return Result.fail(
            order_fk_error(
                exc,
                entity_label=entity_label,
                source_event_id=source_event_id,
                source_connection_id=source_connection_id,
            )
        )
    except DuplicateEntityError:
        return Result.fail(
            entity_conflict_error(
                code=conflict_code, entity_label=entity_label, entity_id=entity_id
            )
        )
    return Result.ok(mapper(target))


__all__ = [
    "entity_conflict_error",
    "fetch_by_pk_mapped",
    "fetch_one_mapped",
    "invalid_source_event_error",
    "order_fk_error",
    "upsert_order_by_lock",
]
