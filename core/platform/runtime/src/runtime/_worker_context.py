"""Protocol-typed RuntimeContext injected into worker activity factories."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from types import MappingProxyType

from audit import RawEventAuditRepositoryPort
from audit.stream_archive.ports import StreamAuditTapPort
from config import RuntimeSettings
from connections import (
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    EntityRecordIngestorRegistry,
    JsonMessagePublisherPort,
    ResolvedConnectionAuth,
    SyncRunRepositoryPort,
    find_active_connection,
    resolve_active_connection,
    resolve_connection_auth,
)
from connectors.contracts import ConnectorClientRegistryPort
from correlation import (
    CorrelationRepositoryPort,
    ExpiredCorrelationHandlerRegistry,
    WorkflowLink,
    WorkflowLinkErrorCode,
    WorkflowLinkKind,
    WorkflowLinkRepositoryPort,
    WorkflowLinkStatus,
)
from database import SessionProviderPort
from delivery_ledger import (
    DeliveryExecutorPort,
    DeliveryLedgerRepositoryPort,
    DeliveryReceipt,
    execute_kafka_ledger_delivery,
)
from entity_map import EntitySyncRouteRepositoryPort, GlobalEntityMapRepositoryPort
from entity_sync import SyncableEntityRegistry
from http_client import HttpClientPort, OAuth2TokenManagerPort, SoapClientPort
from ingress import InboundHandlerRegistry
from policies import PolicyRepositoryPort
from secret_store import SecretProviderPort
from seedwork import DomainError, JsonValue, Result, TransientError, utc_now
from sftp.ports import SftpTransferPort
from storage.bronze import BronzeArchiveReceipt, archive_bronze_payload
from storage.ports import ClaimCheckPort, CompressionCodec, ObjectStoragePort
from strace import TraceRecordLinkRepositoryPort, TraceRepositoryPort
from temporal.index.ports import WorkflowIndexWritePort


@dataclass(frozen=True)
class RuntimeContext:
    """Protocol-typed Layer-1 platform services & connector registry injected into workers."""

    settings: RuntimeSettings
    db_provider: SessionProviderPort
    object_storage: ObjectStoragePort
    claim_check_router: ClaimCheckPort
    http_client: HttpClientPort
    soap_client: SoapClientPort
    connection_repo: ConnectionRepositoryPort
    sync_run_repo: SyncRunRepositoryPort
    raw_event_repo: RawEventAuditRepositoryPort
    delivery_ledger_repo: DeliveryLedgerRepositoryPort
    delivery_executor: DeliveryExecutorPort
    gem_repo: GlobalEntityMapRepositoryPort
    message_publisher: JsonMessagePublisherPort
    sync_route_repo: EntitySyncRouteRepositoryPort | None = None
    connectors: ConnectorClientRegistryPort | None = None
    connector_manifest_path: Path | None = None
    correlation_repo: CorrelationRepositoryPort | None = None
    workflow_link_repo: WorkflowLinkRepositoryPort | None = None
    policy_repo: PolicyRepositoryPort | None = None
    trace_repo: TraceRepositoryPort | None = None
    trace_record_link_repo: TraceRecordLinkRepositoryPort | None = None
    sftp_transfer: SftpTransferPort | None = None
    secret_provider: SecretProviderPort | None = None
    oauth2_token_manager: OAuth2TokenManagerPort | None = None
    environ: Mapping[str, str] | None = None
    mtls_configured: bool = False
    clock: Callable[[], datetime] = utc_now
    entity_ingestors: EntityRecordIngestorRegistry | None = None
    syncable_entities: SyncableEntityRegistry = field(default_factory=lambda: MappingProxyType({}))
    inbound_handlers: InboundHandlerRegistry = field(default_factory=lambda: MappingProxyType({}))
    correlation_expiry_handlers: ExpiredCorrelationHandlerRegistry = field(
        default_factory=lambda: MappingProxyType({})
    )
    stream_audit_tap: StreamAuditTapPort | None = None
    workflow_index_repo: WorkflowIndexWritePort | None = None

    async def find_connection(
        self,
        *,
        categories: str | Sequence[str],
        protocol: ConnectionProtocol,
        slug: str | None = None,
        vendor: str | None = None,
        target_label: str = "external",
    ) -> Result[ConnectionSpec | None, DomainError]:
        """Find one ACTIVE ConnectionSpec by category/protocol, returning Ok(None) if absent."""
        all_conns = await self.connection_repo.list_connections()
        return find_active_connection(
            all_conns,
            categories=categories,
            protocol=protocol,
            slug=slug,
            vendor=vendor,
            target_label=target_label,
        )

    async def resolve_connection(
        self,
        *,
        categories: str | Sequence[str],
        protocol: ConnectionProtocol,
        slug: str | None = None,
        vendor: str | None = None,
        target_label: str = "external",
    ) -> Result[ConnectionSpec, DomainError]:
        """Resolve one required ACTIVE ConnectionSpec by category/protocol (fail-closed)."""
        all_conns = await self.connection_repo.list_connections()
        return resolve_active_connection(
            all_conns,
            categories=categories,
            protocol=protocol,
            slug=slug,
            vendor=vendor,
            target_label=target_label,
        )

    async def resolve_http_auth(
        self,
        connection: ConnectionSpec,
    ) -> Result[ResolvedConnectionAuth, DomainError]:
        """Resolve outbound HTTP headers/OAuth2 token for ``connection`` (fail-closed)."""
        return await resolve_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self.secret_provider,
            oauth2_token_manager=self.oauth2_token_manager,
            mtls_configured=self.mtls_configured,
        )

    async def archive_bronze(
        self,
        *,
        stream_name: str,
        batch_id: str,
        payload_bytes: bytes,
        extension: str = "json",
        content_type: str = "application/json",
        compression: CompressionCodec = CompressionCodec.NONE,
    ) -> Result[BronzeArchiveReceipt, DomainError]:
        """Compute SHA-256 and archive immutable raw bytes to Bronze WORM object storage."""
        return await archive_bronze_payload(
            self.object_storage,
            stream_name=stream_name,
            batch_id=batch_id,
            payload_bytes=payload_bytes,
            extension=extension,
            content_type=content_type,
            compression=compression,
            partition_date_utc=self.clock(),
        )

    async def publish_kafka_idempotent(
        self,
        *,
        topic: str,
        key: str,
        event_type: str,
        idempotency_key: str,
        target_system: str,
        record_count: int,
        payload_bytes: bytes,
        entity_type: str | None = None,
        entity_id: str | None = None,
        contains_pii: bool = True,
        connection: ConnectionSpec | None = None,
        audit_payload_json: JsonValue | None = None,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        fallback_ack_id: str | None = None,
    ) -> Result[DeliveryReceipt, DomainError]:
        """Publish JSON object or array bytes to Kafka via Two-Phase Delivery Ledger."""
        return await execute_kafka_ledger_delivery(
            kafka_publisher=self.message_publisher,
            delivery_executor=self.delivery_executor,
            connection=connection,
            topic=topic,
            key=key,
            event_type=event_type,
            idempotency_key=idempotency_key,
            target_system=target_system,
            entity_type=entity_type,
            entity_id=entity_id,
            contains_pii=contains_pii,
            record_count=record_count,
            payload_bytes=payload_bytes,
            audit_payload_json=audit_payload_json,
            correlation_id=correlation_id,
            headers=headers,
            fallback_ack_id=fallback_ack_id,
        )

    async def register_outbound_correlation(
        self,
        *,
        module_name: str,
        root_workflow_id: str,
        parent_workflow_id: str,
        parent_workflow_type: str,
        child_workflow_type: str,
        correlation_key: str,
        secondary_key: str | None = None,
        item_label: str | None = None,
        waiting_on_label: str | None = None,
        root_trace_id: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
        expires_at_utc: datetime | None = None,
        now_utc: datetime | None = None,
    ) -> Result[int, DomainError]:
        """Register an idempotent WAITING outbound correlation link (fail-closed if unwired)."""
        if self.workflow_link_repo is None:
            return Result.fail(
                TransientError(
                    code=WorkflowLinkErrorCode.UNAVAILABLE.value,
                    message="workflow_link_repo is required to register outbound correlation links.",
                    remediation_hint="Verify workflow_link_repo is wired on worker RuntimeContext.",
                )
            )
        ts = now_utc or self.clock()
        link = WorkflowLink.create(
            module_name=module_name,
            root_workflow_id=root_workflow_id,
            parent_workflow_id=parent_workflow_id,
            parent_workflow_type=parent_workflow_type,
            child_workflow_type=child_workflow_type,
            link_kind=WorkflowLinkKind.ASYNC_CALLBACK,
            status=WorkflowLinkStatus.WAITING,
            correlation_key=correlation_key,
            secondary_key=secondary_key,
            item_label=item_label,
            waiting_on_label=waiting_on_label,
            root_trace_id=root_trace_id,
            connection_id=connection_id,
            vendor=vendor,
            expires_at_utc=expires_at_utc,
            clock=lambda: ts,
        )
        return await self.workflow_link_repo.register_links((link,))


__all__ = ["RuntimeContext"]
