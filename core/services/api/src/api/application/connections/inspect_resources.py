"""Co-located CQRS use cases for native broker topic and file-drop path inspection."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from api.application.connections._shared import (
    append_connection_audit,
    require_aware_now,
    store_unavailable,
    translate_outbound_error,
    utc_now,
)
from api.ports import AuthenticatedOperator, PlatformOpsStorePort
from audit import PlatformAuditAction
from connections import (
    ConnectionRepositoryPort,
    EntityDiscoveryCatalogPort,
    PathInspectionPort,
    PathInspectionResult,
    TopicInspectionPort,
    TopicInspectionResult,
    default_capabilities_for_protocol,
)
from seedwork import (
    TRACE_ID_PREFIX,
    DomainError,
    NotFoundError,
    Result,
    TransientError,
    ValidationError,
    generate_id,
)

MAX_TOPIC_PEEK_LIMIT = 5


@dataclass(frozen=True, slots=True)
class InspectConnectionTopicsCommand:
    """Command to browse Kafka topics and optionally peek bounded recent message samples."""

    connection_id: str
    peek_topic: str | None = None
    peek_limit: int = 0


@dataclass(frozen=True, slots=True)
class InspectConnectionPathsCommand:
    """Command to inspect matching files under a drop-zone directory and glob pattern."""

    connection_id: str
    directory: str = ""
    filename_glob: str | None = None


class InspectConnectionTopicsUseCase:
    """Inspect Kafka/MQ broker topics with fail-closed audit-first PII guard on sample peek."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        topic_inspector: TopicInspectionPort | None,
        ops_store: PlatformOpsStorePort | None,
        discovery_catalog: EntityDiscoveryCatalogPort | None = None,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._repo = connection_repo
        self._inspector = topic_inspector
        self._ops_store = ops_store
        self._catalog = discovery_catalog
        self._clock = clock

    async def execute(
        self,
        cmd: InspectConnectionTopicsCommand,
        *,
        operator: AuthenticatedOperator,
    ) -> Result[TopicInspectionResult, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        if (
            isinstance(cmd.peek_limit, bool)
            or cmd.peek_limit < 0
            or cmd.peek_limit > MAX_TOPIC_PEEK_LIMIT
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_PEEK_LIMIT",
                    message=f"peek_limit must be between 0 and {MAX_TOPIC_PEEK_LIMIT}.",
                    remediation_hint=f"Pass peek_limit in [0, {MAX_TOPIC_PEEK_LIMIT}].",
                )
            )
        clean_peek_topic = cmd.peek_topic.strip() if cmd.peek_topic else None
        if cmd.peek_limit > 0 and not clean_peek_topic:
            return Result.fail(
                ValidationError(
                    code="PEEK_TOPIC_REQUIRED",
                    message="peek_topic is required when peek_limit > 0.",
                    remediation_hint="Provide a topic name to sample or set peek_limit=0.",
                )
            )
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        capabilities = (
            self._catalog.resolve_capabilities_for_vendor(conn.vendor, protocol=conn.protocol)
            if self._catalog is not None
            else default_capabilities_for_protocol(conn.protocol)
        )
        if not capabilities.supports_topic_inspection:
            return Result.fail(
                ValidationError(
                    code="TOPIC_INSPECTION_NOT_SUPPORTED",
                    message=(
                        f"Connection '{conn.name}' ({conn.protocol.value}) does not support "
                        "broker topic inspection."
                    ),
                    remediation_hint="Use topic inspection only on Kafka/message-broker connections.",
                )
            )
        if self._inspector is None:
            return Result.fail(
                TransientError(
                    code="TOPIC_INSPECTOR_UNAVAILABLE",
                    message="Kafka topic inspector is not configured on this API runtime.",
                    remediation_hint="Wire TopicInspectionPort on ApiRuntime.",
                )
            )
        if cmd.peek_limit > 0:
            now_res = require_aware_now(self._clock)
            if now_res.is_err:
                return Result.fail(now_res.unwrap_err())
            trace_id = generate_id(TRACE_ID_PREFIX)
            audit_meta = {
                **operator.audit_context_metadata(),
                "trace_id": trace_id,
                "connection_id": conn.id,
                "peek_topic": clean_peek_topic or "",
                "peek_limit": str(cmd.peek_limit),
            }
            audit_res = await append_connection_audit(
                self._ops_store,
                operator=operator,
                action=PlatformAuditAction.TOPIC_SAMPLE_INSPECTED,
                resource_type="connection",
                resource_id=conn.id,
                reason=f"Inspected up to {cmd.peek_limit} scrubbed samples from topic '{clean_peek_topic}'",
                metadata=audit_meta,
                now=now_res.unwrap(),
            )
            if audit_res.is_err:
                return Result.fail(audit_res.unwrap_err())

        inspect_res = await self._inspector.inspect_topics(
            conn,
            peek_topic=clean_peek_topic if cmd.peek_limit > 0 else None,
            peek_limit=cmd.peek_limit,
        )
        if inspect_res.is_err:
            err = inspect_res.unwrap_err()
            if isinstance(err, ValidationError):
                return Result.fail(err)
            return Result.fail(translate_outbound_error(err))

        return inspect_res


class InspectConnectionPathsUseCase:
    """Inspect matching files under an SFTP / Object Storage file-drop connection."""

    def __init__(
        self,
        *,
        connection_repo: ConnectionRepositoryPort | None,
        path_inspector: PathInspectionPort | None,
        discovery_catalog: EntityDiscoveryCatalogPort | None = None,
    ) -> None:
        self._repo = connection_repo
        self._inspector = path_inspector
        self._catalog = discovery_catalog

    async def execute(
        self,
        cmd: InspectConnectionPathsCommand,
    ) -> Result[PathInspectionResult, DomainError]:
        if self._repo is None:
            return Result.fail(store_unavailable())
        conn = await self._repo.get_by_id(cmd.connection_id)
        if conn is None:
            return Result.fail(
                NotFoundError(
                    code="CONNECTION_NOT_FOUND",
                    message=f"Connection '{cmd.connection_id}' was not found.",
                    remediation_hint="Verify the connection ID.",
                )
            )
        capabilities = (
            self._catalog.resolve_capabilities_for_vendor(conn.vendor, protocol=conn.protocol)
            if self._catalog is not None
            else default_capabilities_for_protocol(conn.protocol)
        )
        if not capabilities.supports_path_inspection:
            return Result.fail(
                ValidationError(
                    code="PATH_INSPECTION_NOT_SUPPORTED",
                    message=(
                        f"Connection '{conn.name}' ({conn.protocol.value}) does not support "
                        "file-drop path inspection."
                    ),
                    remediation_hint="Use path inspection only on SFTP or Object-Storage drop connections.",
                )
            )
        if self._inspector is None:
            return Result.fail(
                TransientError(
                    code="PATH_INSPECTOR_UNAVAILABLE",
                    message="File-drop path inspector is not configured on this API runtime.",
                    remediation_hint="Wire PathInspectionPort on ApiRuntime.",
                )
            )
        res = await self._inspector.list_paths(
            conn,
            directory=cmd.directory,
            glob_pattern=cmd.filename_glob or "*",
            limit=50,
        )
        if res.is_err:
            err = res.unwrap_err()
            if isinstance(err, ValidationError):
                return Result.fail(err)
            return Result.fail(translate_outbound_error(err))
        return res


__all__ = [
    "MAX_TOPIC_PEEK_LIMIT",
    "InspectConnectionPathsCommand",
    "InspectConnectionPathsUseCase",
    "InspectConnectionTopicsCommand",
    "InspectConnectionTopicsUseCase",
]
