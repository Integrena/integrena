"""Generic Step-2 Entity Outbound Sync Processor: parent check, delivery_ledger, GEM update."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping, Sequence
from datetime import UTC, datetime

import structlog

from connections import ConnectionRepositoryPort, ConnectionSpec
from delivery_ledger import (
    DeliveryExecutionRequest,
    DeliveryExecutorPort,
    DeliveryTransport,
    DeliveryTransportFailure,
    DeliveryTransportOutcome,
)
from entity_map import (
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from entity_sync._outbound_target_resolution import (
    build_failed_target_gem,
    build_synced_target_gem,
    resolve_endpoint_path,
    resolve_parent_target_external_id,
)
from entity_sync.contracts import (
    OUTBOUND_FANOUT_MAX_CONCURRENCY,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
    OutboundDispatchOutcome,
)
from entity_sync.ports import (
    EntityOutboundAdapterPort,
    OutboundAdapterReceipt,
    SyncableEntityRegistry,
)
from seedwork import DomainError, ErrorCategory, JsonDict, Result, utc_now

logger = structlog.get_logger(__name__)

AuthHeadersResolver = Callable[[ConnectionSpec], Awaitable[Result[Mapping[str, str], DomainError]]]


class EntityOutboundSyncProcessor:
    """Reusable Step-2 engine dispatching any entity's outbound intents via delivery_ledger."""

    def __init__(
        self,
        *,
        registry: SyncableEntityRegistry,
        gem_repo: GlobalEntityMapRepositoryPort,
        connection_repo: ConnectionRepositoryPort,
        delivery_executor: DeliveryExecutorPort,
        http_adapter: EntityOutboundAdapterPort,
        auth_headers_resolver: AuthHeadersResolver | None = None,
        max_concurrency: int = OUTBOUND_FANOUT_MAX_CONCURRENCY,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._registry = registry
        self._gem = gem_repo
        self._connections = connection_repo
        self._delivery = delivery_executor
        self._http_adapter = http_adapter
        self._auth_resolver = auth_headers_resolver
        self._max_concurrency = max(1, max_concurrency)
        self._clock = clock

    @staticmethod
    def _nack_outcome(
        *,
        intent: EntitySyncOutboundIntent,
        target_external_id: str,
        delivery_ledger_id: str,
        error_code: str,
    ) -> OutboundDispatchOutcome:
        return OutboundDispatchOutcome(
            route_id=intent.route_id,
            group_id=intent.group_id,
            entity_type=intent.entity_type,
            target_connection_id=intent.target_connection_id,
            target_external_id=target_external_id,
            status=GemSyncStatus.FAILED,
            delivery_ledger_id=delivery_ledger_id,
            error_code=error_code,
            requires_broker_nack=True,
        )

    async def _find_existing_target_gem(
        self, intent: EntitySyncOutboundIntent
    ) -> GlobalEntityMapEntry | None:
        rows = await self._gem.list_by_group_for_connection(
            entity_type=intent.entity_type,
            group_id=intent.group_id,
            connection_id=intent.target_connection_id,
        )
        return rows[0] if rows else None

    async def _fail_outcome(
        self,
        *,
        intent: EntitySyncOutboundIntent,
        error_code: str,
        error_summary: str,
        now_utc: datetime,
        target_external_id: str | None = None,
        delivery_ledger_id: str | None = None,
    ) -> OutboundDispatchOutcome:
        existing = await self._find_existing_target_gem(intent)
        entry_res = build_failed_target_gem(
            intent=intent,
            existing=existing,
            error_code=error_code,
            error_summary=error_summary,
            target_external_id=target_external_id,
            now_utc=now_utc,
        )
        gem_persisted = (
            (await self._gem.upsert(entry_res.unwrap())).is_ok if entry_res.is_ok else False
        )
        return OutboundDispatchOutcome(
            route_id=intent.route_id,
            group_id=intent.group_id,
            entity_type=intent.entity_type,
            target_connection_id=intent.target_connection_id,
            target_external_id=target_external_id or intent.target_external_id,
            status=GemSyncStatus.FAILED,
            delivery_ledger_id=delivery_ledger_id,
            error_code=error_code,
            requires_broker_nack=not gem_persisted,
        )

    async def dispatch_intent(self, intent: EntitySyncOutboundIntent) -> OutboundDispatchOutcome:
        now_utc = self._clock().astimezone(UTC)
        adapter = self._registry.get(intent.entity_type)
        if adapter is None:
            return await self._fail_outcome(
                intent=intent,
                error_code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                error_summary=f"Entity type '{intent.entity_type}' is not registered for outbound sync.",
                now_utc=now_utc,
            )
        conn = await self._connections.get_by_id(intent.target_connection_id)
        if conn is None or not conn.endpoint_url:
            return await self._fail_outcome(
                intent=intent,
                error_code=EntitySyncErrorCode.TARGET_CONNECTION_NOT_FOUND.value,
                error_summary="Destination app connection is missing or not configured with an endpoint URL.",
                now_utc=now_utc,
            )
        endpoint_path = resolve_endpoint_path(adapter, intent, conn)
        if endpoint_path is None:
            return await self._fail_outcome(
                intent=intent,
                error_code=EntitySyncErrorCode.OUTBOUND_ENDPOINT_NOT_CONFIGURED.value,
                error_summary=(
                    f"Outbound sync endpoint is not configured for '{intent.entity_type}' "
                    f"on '{conn.name or intent.target_app_slug}'."
                ),
                now_utc=now_utc,
            )
        outbound_fields: JsonDict = dict(intent.canonical_fields)
        parent_group_id: str | None = None
        if (
            intent.operation is not GemOperation.DELETE
            and intent.required_parent_entity_type
            and intent.required_parent_natural_key
        ):
            parent_ext_id, parent_group_id = await resolve_parent_target_external_id(
                self._gem, intent
            )
            if parent_ext_id is None:
                parent_label = intent.required_parent_label or intent.required_parent_entity_type
                target_label = conn.name or intent.target_app_slug
                return await self._fail_outcome(
                    intent=intent,
                    error_code=EntitySyncErrorCode.PARENT_ENTITY_NOT_SYNCED.value,
                    error_summary=(
                        f"Waiting for {parent_label} '{intent.required_parent_natural_key}' "
                        f"to sync to {target_label} first. Sync the {parent_label}, then click Replay."
                    ),
                    now_utc=now_utc,
                )
            if intent.required_parent_field_name:
                outbound_fields[intent.required_parent_field_name] = parent_ext_id

        auth_headers: Mapping[str, str] | None = None
        if self._auth_resolver is not None:
            auth_res = await self._auth_resolver(conn)
            if auth_res.is_err:
                err = auth_res.unwrap_err()
                return await self._fail_outcome(
                    intent=intent, error_code=err.code, error_summary=err.message, now_utc=now_utc
                )
            auth_headers = auth_res.unwrap()

        payload_dict: JsonDict = {
            "operation": intent.operation.value,
            "entityType": intent.entity_type,
            "groupId": intent.group_id,
            "fields": outbound_fields,
        }
        payload_bytes = json.dumps(payload_dict, sort_keys=True, default=str).encode("utf-8")
        captured: list[OutboundAdapterReceipt] = []

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            res = await self._http_adapter.dispatch_entity(
                base_url=conn.endpoint_url,
                endpoint_path=endpoint_path,
                intent=intent,
                payload_fields=outbound_fields,
                auth_headers=auth_headers,
                app_display_name=conn.name or None,
            )
            if res.is_err:
                err = res.unwrap_err()
                return Result.fail(
                    DeliveryTransportFailure(
                        error=err,
                        is_retryable=err.category
                        in (ErrorCategory.TRANSIENT, ErrorCategory.UPSTREAM_FAILURE),
                    )
                )
            receipt = res.unwrap()
            captured.append(receipt)
            return Result.ok(
                DeliveryTransportOutcome(
                    http_status_code=receipt.http_status_code,
                    external_ack_id=receipt.external_id,
                    response_payload_json=receipt.response_payload_json,
                )
            )

        dlv_req = DeliveryExecutionRequest(
            idempotency_key=intent.idempotency_key,
            target_system=conn.slug,
            transport=DeliveryTransport.REST,
            record_count=1,
            payload_bytes=payload_bytes,
            entity_type=intent.entity_type,
            entity_id=intent.group_id,
            contains_pii=adapter.contains_pii,
            trace_id=intent.origin_trace_id,
            correlation_id=intent.source_workflow_id or intent.origin_trace_id,
            request_payload_json=payload_dict,
        )
        dlv_res = await self._delivery.execute(dlv_req, _send)
        if dlv_res.is_err:
            err = dlv_res.unwrap_err()
            return await self._fail_outcome(
                intent=intent, error_code=err.code, error_summary=err.message, now_utc=now_utc
            )

        delivery_receipt = dlv_res.unwrap()
        target_ext_id = (
            captured[0].external_id
            if captured
            else (
                delivery_receipt.external_ack_id
                or intent.target_external_id
                or intent.natural_key
                or intent.group_id
            )
        )
        existing_record = await adapter.get_by_connection_external(
            connection_id=intent.target_connection_id, external_id=target_ext_id
        )
        saved_target_res = await adapter.upsert_outbound_target(
            intent,
            target_external_id=target_ext_id,
            existing_id=existing_record.id if existing_record else None,
            now_utc=now_utc,
        )
        if saved_target_res.is_err:
            err = saved_target_res.unwrap_err()
            return await self._fail_outcome(
                intent=intent,
                error_code=err.code,
                error_summary=err.message,
                now_utc=now_utc,
                target_external_id=target_ext_id,
                delivery_ledger_id=delivery_receipt.delivery_ledger_id,
            )

        existing_gem = await self._find_existing_target_gem(intent)
        gem_res = build_synced_target_gem(
            intent=intent,
            saved_target=saved_target_res.unwrap(),
            target_external_id=target_ext_id,
            external_system=conn.slug,
            parent_group_id=parent_group_id,
            existing_gem=existing_gem,
            now_utc=now_utc,
        )
        if gem_res.is_err:
            err = gem_res.unwrap_err()
            logger.error(
                "entity_sync_target_gem_build_failed",
                entity_type=intent.entity_type,
                group_id=intent.group_id,
                target_connection_id=intent.target_connection_id,
                error_code=err.code,
                trace_id=intent.origin_trace_id,
            )
            return self._nack_outcome(
                intent=intent,
                target_external_id=target_ext_id,
                delivery_ledger_id=delivery_receipt.delivery_ledger_id,
                error_code=err.code,
            )
        gem_save = await self._gem.upsert(gem_res.unwrap())
        if gem_save.is_err:
            return self._nack_outcome(
                intent=intent,
                target_external_id=target_ext_id,
                delivery_ledger_id=delivery_receipt.delivery_ledger_id,
                error_code=gem_save.unwrap_err().code,
            )
        return OutboundDispatchOutcome(
            route_id=intent.route_id,
            group_id=intent.group_id,
            entity_type=intent.entity_type,
            target_connection_id=intent.target_connection_id,
            target_external_id=target_ext_id,
            status=GemSyncStatus.SYNCED,
            delivery_ledger_id=delivery_receipt.delivery_ledger_id,
            http_status_code=delivery_receipt.http_status_code,
        )

    async def dispatch_batch(
        self, intents: Sequence[EntitySyncOutboundIntent]
    ) -> tuple[OutboundDispatchOutcome, ...]:
        if not intents:
            return ()
        sem = asyncio.Semaphore(self._max_concurrency)

        async def _guarded(item: EntitySyncOutboundIntent) -> OutboundDispatchOutcome:
            async with sem:
                return await self.dispatch_intent(item)

        return tuple(await asyncio.gather(*(_guarded(item) for item in intents)))


__all__ = ["AuthHeadersResolver", "EntityOutboundSyncProcessor"]
