"""Domain-agnostic HES REST & Kafka device-command wire transports (Root 2)."""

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
from connectors.runtime._hes_command_contracts import (
    HesWireCommandCancelOutcome,
    HesWireCommandCancelRequest,
    HesWireCommandDispatchOutcome,
    HesWireCommandDispatchRequest,
    HesWireTransportPort,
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

_DEFAULT_HES_COMMANDS_TOPIC_PREFIX = "hes.commands"
_HES_COMMAND_REQUESTED_EVENT_TYPE = "hes.device_command.requested"
_HES_COMMAND_CANCEL_EVENT_TYPE = "hes.device_command.cancel"


def _resolve_hes_command_endpoint(base_url: str) -> str:
    trimmed = base_url.strip().rstrip("/")
    return trimmed if trimmed.endswith("/commands") else f"{trimmed}/commands"


def _resolve_hes_cancel_endpoint(base_url: str, hes_command_id: str) -> str:
    commands_url = _resolve_hes_command_endpoint(base_url)
    return f"{commands_url}/{quote(hes_command_id.strip(), safe='')}/cancel"


def _extract_hes_command_ack_id(resp_json: JsonDict, *, fallback: str) -> str:
    explicit = resp_json.get("hes_command_id")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    return extract_ack_id(resp_json, fallback=fallback)


def _resolve_hes_kafka_topic(
    connection: ConnectionSpec,
    hes_vendor: str,
    *,
    default_prefix: str = _DEFAULT_HES_COMMANDS_TOPIC_PREFIX,
) -> str:
    configured = connection.public_config_json.get("command_topic")
    if isinstance(configured, str) and configured.strip():
        return configured.strip()
    return f"{default_prefix}.{hes_vendor.strip().lower()}"


class RestHesCommandTransport(HesWireTransportPort):
    """REST HES wire transport for ``POST /commands`` and ``POST /commands/{id}/cancel``."""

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
        request: HesWireCommandDispatchRequest,
    ) -> Result[HesWireCommandDispatchOutcome, DomainError]:
        clean_vendor = request.hes_vendor.strip().lower()
        exec_res = await self._post_ledger(
            connection=connection,
            endpoint_url=_resolve_hes_command_endpoint(connection.endpoint_url),
            idempotency_key=f"hes_cmd:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            batch_id=request.batch_id,
            correlation_id=request.correlation_id,
            payload_dict=request.rest_payload,
            error_code_prefix="HES_CMD",
            target_label=f"HES {request.hes_vendor}",
            extract_ack=lambda body: _extract_hes_command_ack_id(body, fallback=request.command_id),
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            HesWireCommandDispatchOutcome(
                hes_vendor=clean_vendor,
                hes_connection_id=connection.id,
                hes_transport=ConnectionProtocol.REST,
                hes_command_id=receipt.external_ack_id or request.command_id,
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
        request: HesWireCommandCancelRequest,
    ) -> Result[HesWireCommandCancelOutcome, DomainError]:
        clean_vendor = (request.hes_vendor or connection.vendor).strip().lower()
        hes_cmd_id = request.hes_command_id.strip() or request.command_id
        exec_res = await self._post_ledger(
            connection=connection,
            endpoint_url=_resolve_hes_cancel_endpoint(connection.endpoint_url, hes_cmd_id),
            idempotency_key=f"hes_cancel:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            batch_id=request.batch_id,
            correlation_id=request.correlation_id,
            payload_dict=request.rest_payload,
            error_code_prefix="HES_CANCEL",
            target_label=f"HES {clean_vendor} cancel",
            extract_ack=lambda body: extract_ack_id(body, fallback=f"cancel:{hes_cmd_id}"),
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
                "Best-effort REST cancel delivered to HES."
                if cancelled
                else "HES reported command could not be cancelled (already terminal or unknown)."
            )
        )
        return Result.ok(
            HesWireCommandCancelOutcome(
                hes_vendor=clean_vendor,
                hes_command_id=hes_cmd_id,
                cancelled=cancelled,
                detail=detail,
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )


class KafkaHesCommandTransport(HesWireTransportPort):
    """Kafka HES command publisher reusing platform/pubsub via JsonMessagePublisherPort."""

    def __init__(
        self,
        *,
        publisher: JsonMessagePublisherPort,
        delivery_executor: DeliveryExecutorPort,
        default_topic_prefix: str = _DEFAULT_HES_COMMANDS_TOPIC_PREFIX,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._publisher = publisher
        self._delivery = delivery_executor
        self._default_topic_prefix = default_topic_prefix.strip().rstrip(".") or (
            _DEFAULT_HES_COMMANDS_TOPIC_PREFIX
        )
        self._clock = clock

    async def dispatch_to_connection(
        self,
        *,
        connection: ConnectionSpec,
        request: HesWireCommandDispatchRequest,
    ) -> Result[HesWireCommandDispatchOutcome, DomainError]:
        clean_vendor = request.hes_vendor.strip().lower()
        topic = _resolve_hes_kafka_topic(
            connection, clean_vendor, default_prefix=self._default_topic_prefix
        )
        exec_res = await execute_kafka_ledger_delivery(
            kafka_publisher=self._publisher,
            delivery_executor=self._delivery,
            connection=connection,
            topic=topic,
            key=request.meter_serial,
            event_type=_HES_COMMAND_REQUESTED_EVENT_TYPE,
            headers={
                "event_type": _HES_COMMAND_REQUESTED_EVENT_TYPE,
                "command_id": request.command_id,
            },
            idempotency_key=f"hes_cmd:{clean_vendor}:{request.command_id}",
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
            HesWireCommandDispatchOutcome(
                hes_vendor=clean_vendor,
                hes_connection_id=connection.id,
                hes_transport=ConnectionProtocol.KAFKA,
                hes_command_id=request.command_id,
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
        request: HesWireCommandCancelRequest,
    ) -> Result[HesWireCommandCancelOutcome, DomainError]:
        clean_vendor = (request.hes_vendor or connection.vendor).strip().lower()
        hes_cmd_id = request.hes_command_id.strip() or request.command_id
        topic = _resolve_hes_kafka_topic(
            connection, clean_vendor, default_prefix=self._default_topic_prefix
        )
        exec_res = await execute_kafka_ledger_delivery(
            kafka_publisher=self._publisher,
            delivery_executor=self._delivery,
            connection=connection,
            topic=topic,
            key=request.meter_serial,
            event_type=_HES_COMMAND_CANCEL_EVENT_TYPE,
            headers={
                "event_type": _HES_COMMAND_CANCEL_EVENT_TYPE,
                "command_id": request.command_id,
            },
            idempotency_key=f"hes_cancel:{clean_vendor}:{request.command_id}",
            target_system=clean_vendor,
            entity_type=request.entity_type,
            entity_id=request.batch_id,
            contains_pii=True,
            record_count=1,
            audit_payload_json=request.kafka_payload,
            payload_bytes=encode_json_bytes(request.kafka_payload),
            correlation_id=request.correlation_id,
            fallback_ack_id=f"cancel:{hes_cmd_id}",
            is_retryable_fn=is_retryable_transport_error,
        )
        if exec_res.is_err:
            return Result.fail(exec_res.unwrap_err())
        receipt = exec_res.unwrap()
        return Result.ok(
            HesWireCommandCancelOutcome(
                hes_vendor=clean_vendor,
                hes_command_id=hes_cmd_id,
                cancelled=True,
                detail="Best-effort Kafka cancel published to HES.",
                delivery_ledger_id=receipt.delivery_ledger_id,
            )
        )


__all__ = [
    "HesWireCommandCancelOutcome",
    "HesWireCommandCancelRequest",
    "HesWireCommandDispatchOutcome",
    "HesWireCommandDispatchRequest",
    "HesWireTransportPort",
    "KafkaHesCommandTransport",
    "RestHesCommandTransport",
]
