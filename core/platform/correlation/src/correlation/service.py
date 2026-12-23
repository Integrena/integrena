"""Industry-agnostic StreamCorrelationResolverPort backed by CorrelationRepositoryPort."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime

import structlog
from sqlalchemy.exc import SQLAlchemyError

from correlation.ports import CorrelationRepositoryPort
from database import DatabaseError
from security import scrub_string_value
from seedwork import DomainError, JsonDict, Result, TransientError
from temporal import StreamCorrelationResolverPort, StreamSignalTarget

logger = structlog.get_logger(__name__)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _extract_nested_str(payload: Mapping[str, object], path: str) -> str | None:
    current: object = payload
    for segment in path.split("."):
        if not isinstance(current, Mapping):
            return None
        current = current.get(segment)
    if isinstance(current, str):
        cleaned = current.strip()
        return cleaned or None
    return None


class PlatformStreamCorrelationResolver(StreamCorrelationResolverPort):
    """Generic Layer-1 signal resolver replacing per-vertical stream correlation classes."""

    def __init__(
        self,
        repository: CorrelationRepositoryPort,
        *,
        module_name: str,
        fallback_key_paths: Sequence[str] = (),
        vendor_key_path: str | None = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        clean_mod = module_name.strip().lower()
        if not clean_mod:
            raise ValueError("module_name must be non-blank.")
        self._repository = repository
        self._module_name = clean_mod
        self._fallback_key_paths = tuple(p.strip() for p in fallback_key_paths if p.strip())
        self._vendor_key_path = vendor_key_path.strip() if vendor_key_path else None
        self._clock = clock

    async def resolve_signal_target(
        self,
        *,
        correlation_key: str,
        payload: JsonDict,
    ) -> Result[StreamSignalTarget | None, DomainError]:
        try:
            vendor = (
                _extract_nested_str(payload, self._vendor_key_path)
                if self._vendor_key_path is not None
                else None
            )
            record = await self._repository.find_by_key(
                correlation_key=correlation_key,
                module_name=self._module_name,
                vendor=vendor,
            )
            if record is None:
                candidate_keys: list[str] = [correlation_key]
                for path in self._fallback_key_paths:
                    extracted = _extract_nested_str(payload, path)
                    if extracted and extracted not in candidate_keys:
                        candidate_keys.append(extracted)
                for candidate in candidate_keys:
                    record = await self._repository.find_by_secondary_key(
                        secondary_key=candidate,
                        module_name=self._module_name,
                        vendor=vendor,
                    )
                    if record is not None:
                        break
            if record is None:
                return Result.ok(None)
            return Result.ok(
                StreamSignalTarget(
                    workflow_id=record.workflow_id,
                    record_id=record.id,
                    is_terminal=record.is_terminal,
                )
            )
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            scrubbed = scrub_string_value(str(exc))
            logger.exception(
                "platform_stream_correlation_db_error",
                module_name=self._module_name,
                correlation_key=correlation_key,
                error=scrubbed,
            )
            return Result.fail(
                TransientError(
                    code="STREAM_CORRELATION_DB_UNAVAILABLE",
                    message=f"Transient database error during signal correlation lookup: {scrubbed}",
                    remediation_hint="Retry processing the stream batch after DB connectivity recovers.",
                )
            )

    async def record_late_signal(
        self,
        *,
        record_id: str,
        payload: JsonDict,
    ) -> Result[None, DomainError]:
        try:
            res = await self._repository.record_late_signal(
                correlation_id=record_id,
                payload=payload,
                received_at_utc=self._clock().astimezone(UTC),
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
            return Result.ok(None)
        except (DatabaseError, SQLAlchemyError, TimeoutError, ConnectionError, OSError) as exc:
            scrubbed = scrub_string_value(str(exc))
            logger.exception(
                "platform_stream_late_signal_db_error",
                module_name=self._module_name,
                record_id=record_id,
                error=scrubbed,
            )
            return Result.fail(
                TransientError(
                    code="STREAM_LATE_SIGNAL_DB_UNAVAILABLE",
                    message=f"Transient database error persisting late signal audit: {scrubbed}",
                    remediation_hint="Retry processing the stream batch after DB connectivity recovers.",
                )
            )


__all__ = ["PlatformStreamCorrelationResolver"]
