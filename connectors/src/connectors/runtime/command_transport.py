"""Industry-agnostic REST & Kafka outbound command wire transports (Root 2)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from urllib.parse import quote

from connections import (
    ConnectionProtocol,
    ConnectionSecretLookupPort,
    ConnectionSpec,
    JsonMessagePublisherPort,
    resolve_connection_auth,
)
from connectors.runtime.command_contracts import (
    WireCommandCancelOutcome,
    WireCommandCancelRequest,
    WireCommandDispatchOutcome,
    WireCommandDispatchRequest,
    WireCommandTransportPort,
)
from connectors.runtime.http_delivery import (
    encode_json_bytes,
    execute_http_ledger_delivery,
    sanitize_header_value,
    utc_now,
)
from delivery_ledger import (
    DeliveryExecutorPort,
    DeliveryReceipt,
    execute_kafka_ledger_delivery,
)
from http_client import HttpClientPort, OAuth2TokenManagerPort
from http_client.response_parsing import extract_ack_id, is_retryable_transport_error
from seedwork import DomainError, JsonDict, Result

_DEFAULT_COMMANDS_TOPIC_PREFIX = "outbound.commands"


def _resolve_command_endpoint(base_url: str) -> str:
    trimmed = base_url.strip().rstrip("/")
    return trimmed if trimmed.endswith("/commands") else f"{trimmed}/commands"


def _resolve_cancel_endpoint(base_url: str, external_command_id: str) -> str:
    commands_url = _resolve_command_endpoint(base_url)
    return f"{commands_url}/{quote(external_command_id.strip(), safe='')}/cancel"


def _extract_command_ack_id(
    resp_json: JsonDict, *, fallback: str, ack_id_field: str | None = None
) -> str:
    if ack_id_field:
        explicit = resp_json.get(ack_id_field)
        if isinstance(explicit, str) and explicit.strip():
            return explicit.strip()
    return extract_ack_id(resp_json, fallback=fallback)


def _resolve_kafka_command_topic(
    connection: ConnectionSpec,
    vendor: str,
    *,
    default_prefix: str = _DEFAULT_COMMANDS_TOPIC_PREFIX,
) -> str:
    configured = connection.public_config_json.get("command_topic")
    if isinstance(configured, str) and configured.strip():
        return configured.strip()
    return f"{default_prefix}.{vendor.strip().lower()}"


class RestCommandTransport(WireCommandTransportPort):
    """REST command wire transport for ``POST /commands`` and ``POST /commands/{id}/cancel``."""

    def __init__(
        self,
        *,
        http_client: HttpClientPort,
        delivery_executor: DeliveryExecutorPort,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_configured: bool = False,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._http = http_client
        self._delivery = delivery_executor
        self._secrets = secret_provider
        self._oauth2_tokens = oauth2_token_manager
        self._mtls_configured = mtls_configured
        self._clock = clock

    async def _post_ledger(
        self,
        *,
        connection: ConnectionSpec,
        endpoint_url: str,
        idempotency_key: str,
        target_system: str,
        entity_type: str,
        batch_id: str,
        correlation_id: str,
        payload_dict: JsonDict,
        error_code_prefix: str,
        target_label: str,
        extract_ack: Callable[[JsonDict], str],
    ) -> Result[DeliveryReceipt, DomainError]:
        auth_res = await resolve_connection_auth(
            connection_id=connection.id,
            auth_type=connection.auth_type,
            secret_ref=connection.secret_ref,
            secret_provider=self._secrets,
            oauth2_token_manager=self._oauth2_tokens,
            mtls_configured=self._mtls_configured,
        )
        if auth_res.is_err:
            return Result.fail(auth_res.unwrap_err())
        resolved_auth = auth_res.unwrap()
        headers: dict[str, str] = {
            **resolved_auth.headers,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Idempotency-Key": idempotency_key,
            "X-Correlation-Id": sanitize_header_value(correlation_id),
        }
        return await execute_http_ledger_delivery(
            http_client=self._http,
            delivery_executor=self._delivery,
            endpoint_url=endpoint_url,
            headers=headers,
            idempotency_key=idempotency_key,
            target_system=target_system,
            entity_type=entity_type,
            entity_id=batch_id,
            record_count=1,
            payload_dict=payload_dict,
            payload_bytes=encode_json_bytes(payload_dict),
            correlation_id=correlation_id,
            error_code_prefix=error_code_prefix,
            target_label=target_label,
            extract_ack=extract_ack,
        )

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandDispatchRequest,
    ) -> Result[WireCommandDispatchOutcome, DomainError]:
        clean_vendor = request.vendor.strip().lower()
        exec_res = await self._post_ledger(
            connection=connection,
            endpoint_url=_resolve_command_endpoint(connection.endpoint_url),
            idempotency_key=f"{request.idempotency_prefix}:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            batch_id=request.batch_id,
            correlation_id=request.correlation_id,
            payload_dict=request.rest_payload,
            error_code_prefix=request.error_code_prefix,
            target_label=f"{request.target_label_prefix} {request.vendor}",
            extract_ack=lambda body: _extract_command_ack_id(
                body, fallback=request.command_id, ack_id_field=request.ack_id_field
            ),
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            WireCommandDispatchOutcome(
                vendor=clean_vendor,
                connection_id=connection.id,
                transport=ConnectionProtocol.REST,
                external_command_id=receipt.external_ack_id or request.command_id,
                http_status_code=receipt.http_status_code,
                response_payload_json=receipt.response_payload_json,
                dispatched_at_utc=self._clock().astimezone(UTC),
                delivery_ledger_id=receipt.delivery_ledger_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandCancelRequest,
    ) -> Result[WireCommandCancelOutcome, DomainError]:
        clean_vendor = (request.vendor or connection.vendor).strip().lower()
        ext_cmd_id = request.external_command_id.strip() or request.command_id
        exec_res = await self._post_ledger(
            connection=connection,
            endpoint_url=_resolve_cancel_endpoint(connection.endpoint_url, ext_cmd_id),
            idempotency_key=f"{request.idempotency_prefix}:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            batch_id=request.batch_id,
            correlation_id=request.correlation_id,
            payload_dict=request.rest_payload,
            error_code_prefix=request.error_code_prefix,
            target_label=f"{request.target_label_prefix} {clean_vendor} cancel",
            extract_ack=lambda body: extract_ack_id(body, fallback=f"cancel:{ext_cmd_id}"),
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        resp_body = receipt.response_payload_json or {}
        raw_cancelled = resp_body.get("cancelled")
        cancelled = raw_cancelled if isinstance(raw_cancelled, bool) else True
        raw_detail = resp_body.get("detail") or resp_body.get("message")
        detail = (
            raw_detail.strip()
            if isinstance(raw_detail, str) and raw_detail.strip()
            else (
                "Best-effort REST cancel delivered."
                if cancelled
                else "Upstream reported command could not be cancelled (already terminal or unknown)."
            )
        )
        return Result.ok(
            WireCommandCancelOutcome(
                vendor=clean_vendor,
                external_command_id=ext_cmd_id,
                cancelled=cancelled,
                detail=detail,
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )


class KafkaCommandTransport(WireCommandTransportPort):
    """Kafka command publisher reusing platform/pubsub via JsonMessagePublisherPort."""

    def __init__(
        self,
        *,
        publisher: JsonMessagePublisherPort,
        delivery_executor: DeliveryExecutorPort,
        default_topic_prefix: str = _DEFAULT_COMMANDS_TOPIC_PREFIX,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._publisher = publisher
        self._delivery = delivery_executor
        self._default_topic_prefix = default_topic_prefix.strip().rstrip(".") or (
            _DEFAULT_COMMANDS_TOPIC_PREFIX
        )
        self._clock = clock

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandDispatchRequest,
    ) -> Result[WireCommandDispatchOutcome, DomainError]:
        clean_vendor = request.vendor.strip().lower()
        topic = _resolve_kafka_command_topic(
            connection, clean_vendor, default_prefix=self._default_topic_prefix
        )
        exec_res = await execute_kafka_ledger_delivery(
            kafka_publisher=self._publisher,
            delivery_executor=self._delivery,
            connection=connection,
            topic=topic,
            key=request.partition_key,
            event_type=request.event_type,
            headers={
                "event_type": request.event_type,
                "command_id": request.command_id,
            },
            idempotency_key=f"{request.idempotency_prefix}:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            entity_id=request.batch_id,
            contains_pii=True,
            record_count=1,
            audit_payload_json=request.kafka_payload,
            payload_bytes=encode_json_bytes(request.kafka_payload),
            correlation_id=request.correlation_id,
            fallback_ack_id=request.command_id,
            is_retryable_fn=is_retryable_transport_error,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            WireCommandDispatchOutcome(
                vendor=clean_vendor,
                connection_id=connection.id,
                transport=ConnectionProtocol.KAFKA,
                external_command_id=request.command_id,
                http_status_code=202,
                response_payload_json=None,
                dispatched_at_utc=self._clock().astimezone(UTC),
                delivery_ledger_id=receipt.delivery_ledger_id,
                was_idempotent_replay=receipt.was_idempotent_replay,
            )
        )

    async def cancel_on_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: WireCommandCancelRequest,
    ) -> Result[WireCommandCancelOutcome, DomainError]:
        clean_vendor = (request.vendor or connection.vendor).strip().lower()
        ext_cmd_id = request.external_command_id.strip() or request.command_id
        topic = _resolve_kafka_command_topic(
            connection, clean_vendor, default_prefix=self._default_topic_prefix
        )
        exec_res = await execute_kafka_ledger_delivery(
            kafka_publisher=self._publisher,
            delivery_executor=self._delivery,
            connection=connection,
            topic=topic,
            key=request.partition_key,
            event_type=request.event_type,
            headers={
                "event_type": request.event_type,
                "command_id": request.command_id,
            },
            idempotency_key=f"{request.idempotency_prefix}:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            entity_id=request.batch_id,
            contains_pii=True,
            record_count=1,
            audit_payload_json=request.kafka_payload,
            payload_bytes=encode_json_bytes(request.kafka_payload),
            correlation_id=request.correlation_id,
            fallback_ack_id=f"cancel:{ext_cmd_id}",
            is_retryable_fn=is_retryable_transport_error,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            WireCommandCancelOutcome(
                vendor=clean_vendor,
                external_command_id=ext_cmd_id,
                cancelled=True,
                detail="Best-effort Kafka cancel published.",
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )


__all__ = [
    "KafkaCommandTransport",
    "RestCommandTransport",
    "WireCommandCancelOutcome",
    "WireCommandCancelRequest",
    "WireCommandDispatchOutcome",
    "WireCommandDispatchRequest",
    "WireCommandTransportPort",
]
