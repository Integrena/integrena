"""Step-2 Consumer Outbound Sync Processor: bounded fan-out, delivery_ledger audit, GEM update."""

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
from energy.domain.models import ConsumerRepositoryPort, EnergyEntity
from energy.use_cases.entity_sync._consumer_mapper import (
    build_outbound_target_consumer,
    build_synced_target_gem_entry,
    opt_clean_str,
)
from energy.use_cases.entity_sync.contracts import (
    OUTBOUND_FANOUT_MAX_CONCURRENCY,
    PENDING_EXTERNAL_ID_PREFIX,
    EntitySyncErrorCode,
    EntitySyncOutboundIntent,
    OutboundDispatchOutcome,
)
from energy.use_cases.entity_sync.ports import EntityOutboundAdapterPort, OutboundAdapterReceipt
from entity_map import (
    GemLifecycleState,
    GemMatchStatus,
    GemSyncStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from security import scrub_string_value
from seedwork import DomainError, ErrorCategory, JsonDict, Result, utc_now

_CONSUMER_ENTITY_TYPE = EnergyEntity.CONSUMER.value
_MAX_ERROR_SUMMARY_CHARS = 500
logger = structlog.get_logger(__name__)

AuthHeadersResolver = Callable[[ConnectionSpec], Awaitable[Result[Mapping[str, str], DomainError]]]


class ConsumerOutboundSyncProcessor:
    """Reusable Step-2 engine dispatching Consumer intents with delivery_ledger & GEM updates."""

    def __init__(
        self,
        *,
        consumer_repo: ConsumerRepositoryPort,
        gem_repo: GlobalEntityMapRepositoryPort,
        connection_repo: ConnectionRepositoryPort,
        delivery_executor: DeliveryExecutorPort,
        adapters: Mapping[str, EntityOutboundAdapterPort],
        auth_headers_resolver: AuthHeadersResolver | None = None,
        max_concurrency: int = OUTBOUND_FANOUT_MAX_CONCURRENCY,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._consumers = consumer_repo
        self._gem = gem_repo
        self._connections = connection_repo
        self._delivery = delivery_executor
        self._adapters = dict(adapters)
        self._auth_resolver = auth_headers_resolver
        self._max_concurrency = max(1, max_concurrency)
        self._clock = clock

    def _resolve_adapter(
        self, intent: EntitySyncOutboundIntent, conn: ConnectionSpec
    ) -> EntityOutboundAdapterPort | None:
        for key in (intent.target_app_slug, conn.vendor, conn.slug):
            if key and key in self._adapters:
                return self._adapters[key]
        return None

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
            entity_type=_CONSUMER_ENTITY_TYPE,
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
        gem_persisted = False
        safe_summary = scrub_string_value(error_summary)[:_MAX_ERROR_SUMMARY_CHARS]
        existing = await self._find_existing_target_gem(intent)
        if existing is not None:
            failed_res = existing.with_sync_failure(
                error_code=error_code,
                error_summary=safe_summary,
                failed_at_utc=max(now_utc, existing.updated_at_utc),
                trace_id=intent.origin_trace_id,
            )
            if failed_res.is_ok:
                gem_persisted = (await self._gem.upsert(failed_res.unwrap())).is_ok
        else:
            account_key = (
                opt_clean_str(intent.canonical_fields.get("account_number")) or intent.group_id
            )
            pending_ext = (
                target_external_id
                or intent.target_external_id
                or f"{PENDING_EXTERNAL_ID_PREFIX}{intent.group_id}"
            )
            entry_res = GlobalEntityMapEntry.create(
                group_id=intent.group_id,
                entity_type=_CONSUMER_ENTITY_TYPE,
                canonical_row_id=intent.group_id,
                connection_id=intent.target_connection_id,
                external_system=intent.target_app_slug,
                external_entity=intent.target_external_entity,
                external_id=pending_ext,
                natural_key=account_key,
                is_origin=False,
                lifecycle_state=GemLifecycleState.ACTIVE,
                match_status=GemMatchStatus.MATCHED,
                sync_status=GemSyncStatus.FAILED,
                last_error_code=error_code,
                last_error_summary=safe_summary,
                last_operation=intent.operation,
                last_trace_id=intent.origin_trace_id,
                last_event_at_utc=intent.source_updated_at_utc,
                now_utc=now_utc,
            )
            if entry_res.is_ok:
                gem_persisted = (await self._gem.upsert(entry_res.unwrap())).is_ok
        return OutboundDispatchOutcome(
            route_id=intent.route_id,
            group_id=intent.group_id,
            target_connection_id=intent.target_connection_id,
            target_external_id=target_external_id or intent.target_external_id,
            status=GemSyncStatus.FAILED,
            delivery_ledger_id=delivery_ledger_id,
            error_code=error_code,
            requires_broker_nack=not gem_persisted,
        )

    async def dispatch_intent(self, intent: EntitySyncOutboundIntent) -> OutboundDispatchOutcome:
        now_utc = self._clock().astimezone(UTC)
        conn = await self._connections.get_by_id(intent.target_connection_id)
        if conn is None or not conn.endpoint_url:
            return await self._fail_outcome(
                intent=intent,
                error_code=EntitySyncErrorCode.TARGET_CONNECTION_NOT_FOUND.value,
                error_summary="Destination app connection is missing or not configured with an endpoint URL.",
                now_utc=now_utc,
            )
        adapter = self._resolve_adapter(intent, conn)
        if adapter is None:
            return await self._fail_outcome(
                intent=intent,
                error_code=EntitySyncErrorCode.OUTBOUND_ADAPTER_NOT_REGISTERED.value,
                error_summary=f"Outbound consumer sync is not configured for '{intent.target_app_slug}'.",
                now_utc=now_utc,
            )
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
            "groupId": intent.group_id,
            "fields": dict(intent.canonical_fields),
        }
        payload_bytes = json.dumps(payload_dict, sort_keys=True, default=str).encode("utf-8")
        captured: list[OutboundAdapterReceipt] = []

        async def _send() -> Result[DeliveryTransportOutcome, DeliveryTransportFailure]:
            res = await adapter.dispatch_consumer(
                base_url=conn.endpoint_url, intent=intent, auth_headers=auth_headers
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
            entity_type=_CONSUMER_ENTITY_TYPE,
            entity_id=intent.group_id,
            contains_pii=True,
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
                or opt_clean_str(intent.canonical_fields.get("account_number"))
                or intent.group_id
            )
        )
        existing_consumer = await self._consumers.get_by_connection_external(
            connection_id=intent.target_connection_id, external_entity_id=target_ext_id
        )
        target_consumer_res = build_outbound_target_consumer(
            intent=intent,
            target_external_id=target_ext_id,
            existing_id=existing_consumer.id if existing_consumer else None,
            now_utc=now_utc,
        )
        saved_target_res = (
            await self._consumers.upsert(target_consumer_res.unwrap())
            if target_consumer_res.is_ok
            else target_consumer_res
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
        saved_target = saved_target_res.unwrap()

        existing_gem = await self._find_existing_target_gem(intent)
        gem_res = build_synced_target_gem_entry(
            intent=intent,
            saved_target=saved_target,
            target_external_id=target_ext_id,
            external_system=conn.slug,
            existing_gem_id=existing_gem.id if existing_gem else None,
            now_utc=now_utc,
        )
        if gem_res.is_err:
            err = gem_res.unwrap_err()
            logger.error(
                "entity_sync_target_gem_build_failed",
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


__all__ = ["AuthHeadersResolver", "ConsumerOutboundSyncProcessor"]
