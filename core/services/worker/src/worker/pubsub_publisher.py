"""Connection-backed command message publisher routing per connection or default cell broker."""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

import structlog

from connections import (
    ConnectionSecretLookupPort,
    ConnectionSpec,
    JsonBatchMessage,
    JsonMessagePublisherPort,
)
from http_client import OAuth2TokenManagerPort
from pubsub import (
    BrokerScheme,
    ConnectionBrokerPool,
    MessagePublisherPort,
    PubSubEnvelope,
)
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError
from worker.broker_profile import build_broker_connection_profile

logger = structlog.get_logger(__name__)

_DEFAULT_COMMAND_EVENT_TYPE = "platform.command"
_RESERVED_PUBSUB_HEADERS: frozenset[str] = frozenset(
    {"x-event-id", "x-event-type", "x-produced-at-utc", "x-correlation-id", "x-schema-id"}
)
_FATAL_PRODUCER_ERROR_CODES: frozenset[str] = frozenset({"KAFKA_PRODUCER_FATAL", "PRODUCER_CLOSED"})
DEFAULT_BROKER_UNCONFIGURED_CODE = "DEFAULT_BROKER_UNCONFIGURED"


class ConnectionBackedCommandMessagePublisher(JsonMessagePublisherPort):
    """Routes command publishes to per-connection external brokers or the internal cell bus."""

    def __init__(
        self,
        *,
        default_publisher: MessagePublisherPort | None = None,
        broker_pool: ConnectionBrokerPool,
        default_publisher_factory: Callable[[], MessagePublisherPort] | None = None,
        secret_provider: ConnectionSecretLookupPort | None = None,
        oauth2_token_manager: OAuth2TokenManagerPort | None = None,
        mtls_dir: Path | None = None,
        allow_plaintext_brokers: bool = False,
    ) -> None:
        self._default_publisher = default_publisher
        self._default_publisher_factory = default_publisher_factory
        self._broker_pool = broker_pool
        self._secret_provider = secret_provider
        self._oauth2_token_manager = oauth2_token_manager
        self._mtls_dir = mtls_dir
        self._allow_plaintext_brokers = allow_plaintext_brokers
        self._default_started = False
        self._closed = False
        self._start_lock = asyncio.Lock()

    async def _ensure_default_started(self) -> Result[MessagePublisherPort, DomainError]:
        async with self._start_lock:
            if self._closed:
                return Result.fail(
                    TransientError(
                        code="BROKER_POOL_CLOSED",
                        message="Command message publisher is closing or closed.",
                        remediation_hint="Retry publication on an active worker instance.",
                    )
                )
            if self._default_publisher is None:
                return Result.fail(
                    ValidationError(
                        code=DEFAULT_BROKER_UNCONFIGURED_CODE,
                        message="No default cell Kafka broker is configured (batch-only cell).",
                        remediation_hint=(
                            "Configure INTEGRENA_KAFKA_BOOTSTRAP_SERVERS or attach an explicit "
                            "broker connection to publish messages."
                        ),
                    )
                )
            if not self._default_started:
                try:
                    await self._default_publisher.start()
                except ValueError as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.exception("kafka_command_publisher_config_invalid", error=safe_err)
                    return Result.fail(
                        ValidationError(
                            code="INVALID_BROKER_CONFIG",
                            message=f"Invalid default Kafka command publisher config: {safe_err}",
                            remediation_hint=(
                                "Verify INTEGRENA_KAFKA_* bootstrap, TLS, and SASL configuration."
                            ),
                        )
                    )
                except (OSError, TimeoutError, RuntimeError) as exc:
                    safe_err = scrub_string_value(str(exc))
                    logger.exception("kafka_command_publisher_start_failed", error=safe_err)
                    return Result.fail(
                        TransientError(
                            code="BROKER_PUBLISHER_START_FAILED",
                            message=f"Failed to start default Kafka command publisher: {safe_err}",
                            remediation_hint=(
                                "Verify Kafka broker connectivity, TLS configuration, and credentials."
                            ),
                        )
                    )
                self._default_started = True
            return Result.ok(self._default_publisher)

    async def _reset_default_publisher(self, failed_publisher: MessagePublisherPort) -> None:
        to_close: MessagePublisherPort | None = None
        async with self._start_lock:
            if self._default_publisher is failed_publisher:
                to_close = self._default_publisher
                self._default_started = False
                if not self._closed and self._default_publisher_factory is not None:
                    self._default_publisher = self._default_publisher_factory()
        if to_close is not None:
            try:
                await to_close.close()
            except Exception as exc:  # Cleanup boundary must not mask retryable error
                logger.exception(
                    "default_broker_publisher_close_failed",
                    error=scrub_string_value(str(exc)),
                )

    async def _publish_external_connection(
        self, *, connection: ConnectionSpec, dest_uri: str, envelope: PubSubEnvelope
    ) -> Result[str, DomainError]:
        res = await self._publish_external_grouped(
            connection=connection, grouped={dest_uri: [(0, envelope)]}, total_count=1
        )
        return Result.ok(res.unwrap()[0]) if res.is_ok else Result.fail(res.unwrap_err())

    async def _publish_external_grouped(
        self,
        *,
        connection: ConnectionSpec,
        grouped: Mapping[str, Sequence[tuple[int, PubSubEnvelope]]],
        total_count: int,
    ) -> Result[tuple[str, ...], DomainError]:
        profile_res = build_broker_connection_profile(
            connection,
            secret_provider=self._secret_provider,
            oauth2_token_manager=self._oauth2_token_manager,
            mtls_dir=self._mtls_dir,
            allow_plaintext_brokers=self._allow_plaintext_brokers,
        )
        if profile_res.is_err:
            return Result.fail(profile_res.unwrap_err())
        profile, oauth_provider = profile_res.unwrap()
        msg_ids = [""] * total_count
        leased_pub: MessagePublisherPort | None = None
        async with self._broker_pool.acquire_publisher(
            profile, oauth_token_provider=oauth_provider
        ) as pub_res:
            if pub_res.is_err:
                return Result.fail(pub_res.unwrap_err())
            leased_pub = pub_res.unwrap()
            send_res = await self._send_grouped_batches(leased_pub, grouped, msg_ids)

        if send_res.is_err:
            err = send_res.unwrap_err()
            if err.code in _FATAL_PRODUCER_ERROR_CODES:
                logger.error(
                    "external_broker_producer_invalidated_after_fatal_error",
                    connection_id=connection.id,
                    connection_slug=connection.slug,
                    error_code=err.code,
                )
                await self._broker_pool.invalidate(connection.id, expected_publisher=leased_pub)
                return Result.fail(
                    TransientError(
                        code="BROKER_PUBLISH_FAILED",
                        message=(
                            f"External broker producer for '{connection.slug}' entered a fatal "
                            f"state ({err.code}) and was invalidated for retry."
                        ),
                        remediation_hint="DeliveryExecutor will recreate the producer on retry.",
                    )
                )
            return Result.fail(err)
        return Result.ok(tuple(msg_ids))

    def _build_envelope(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None,
        headers: Mapping[str, str] | None,
        event_type: str,
    ) -> Result[tuple[str, PubSubEnvelope], DomainError]:
        hdrs = {
            k: v
            for k, v in (headers or {}).items()
            if k.strip().lower() not in _RESERVED_PUBSUB_HEADERS
        }
        env_res = PubSubEnvelope.create(
            event_type=event_type.strip() or _DEFAULT_COMMAND_EVENT_TYPE,
            payload_bytes=payload_bytes,
            partition_key=key,
            correlation_id=correlation_id,
            headers=hdrs or None,
        )
        if env_res.is_err:
            return Result.fail(env_res.unwrap_err())
        dest_uri = topic if "://" in topic else f"{BrokerScheme.KAFKA.value}://{topic}"
        return Result.ok((dest_uri, env_res.unwrap()))

    async def publish_json(
        self,
        *,
        topic: str,
        key: str,
        payload_bytes: bytes,
        correlation_id: str | None = None,
        headers: Mapping[str, str] | None = None,
        event_type: str = _DEFAULT_COMMAND_EVENT_TYPE,
        connection: ConnectionSpec | None = None,
    ) -> Result[str, DomainError]:
        built = self._build_envelope(
            topic=topic,
            key=key,
            payload_bytes=payload_bytes,
            correlation_id=correlation_id,
            headers=headers,
            event_type=event_type,
        )
        if built.is_err:
            return Result.fail(built.unwrap_err())
        dest_uri, envelope = built.unwrap()
        if connection is not None:
            return await self._publish_external_connection(
                connection=connection, dest_uri=dest_uri, envelope=envelope
            )
        start_res = await self._ensure_default_started()
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        active_default = start_res.unwrap()
        pub_res = await active_default.publish(dest_uri, envelope)
        if pub_res.is_err:
            err = pub_res.unwrap_err()
            if err.code in _FATAL_PRODUCER_ERROR_CODES:
                logger.error("default_broker_producer_reset_after_fatal_error", error_code=err.code)
                await self._reset_default_publisher(active_default)
                return Result.fail(
                    TransientError(
                        code="BROKER_PUBLISH_FAILED",
                        message=f"Default cell broker producer entered a fatal state ({err.code}) and was reset for retry.",
                        remediation_hint="DeliveryExecutor will recreate the producer on retry.",
                    )
                )
            return Result.fail(err)
        return Result.ok(pub_res.unwrap().message_id)

    async def _send_grouped_batches(
        self,
        publisher: MessagePublisherPort,
        grouped: Mapping[str, Sequence[tuple[int, PubSubEnvelope]]],
        msg_ids: list[str],
    ) -> Result[None, DomainError]:
        for dest_uri, indexed_envs in grouped.items():
            if len(indexed_envs) == 1:
                orig_idx, env = indexed_envs[0]
                one_res = await publisher.publish(dest_uri, env)
                if one_res.is_err:
                    return Result.fail(one_res.unwrap_err())
                msg_ids[orig_idx] = one_res.unwrap().message_id
                continue
            send_res = await publisher.publish_batch(dest_uri, [env for _, env in indexed_envs])
            if send_res.is_err:
                return Result.fail(send_res.unwrap_err())
            for (orig_idx, _), receipt in zip(indexed_envs, send_res.unwrap(), strict=True):
                msg_ids[orig_idx] = receipt.message_id
        return Result.ok(None)

    async def publish_json_batch(
        self, *, messages: Sequence[JsonBatchMessage], connection: ConnectionSpec | None = None
    ) -> Result[tuple[str, ...], DomainError]:
        """Publish a batch of messages pipelined per topic in one flush() per destination topic."""
        if not messages:
            return Result.ok(())
        grouped: dict[str, list[tuple[int, PubSubEnvelope]]] = defaultdict(list)
        for idx, item in enumerate(messages):
            built = self._build_envelope(
                topic=item.topic,
                key=item.key,
                payload_bytes=item.payload_bytes,
                correlation_id=item.correlation_id,
                headers=item.headers,
                event_type=item.event_type,
            )
            if built.is_err:
                return Result.fail(built.unwrap_err())
            dest_uri, envelope = built.unwrap()
            grouped[dest_uri].append((idx, envelope))

        if connection is not None:
            return await self._publish_external_grouped(
                connection=connection, grouped=grouped, total_count=len(messages)
            )
        start_res = await self._ensure_default_started()
        if start_res.is_err:
            return Result.fail(start_res.unwrap_err())
        active_default = start_res.unwrap()
        msg_ids = [""] * len(messages)
        res = await self._send_grouped_batches(active_default, grouped, msg_ids)
        if res.is_err:
            err = res.unwrap_err()
            if err.code in _FATAL_PRODUCER_ERROR_CODES:
                await self._reset_default_publisher(active_default)
            return Result.fail(err)
        return Result.ok(tuple(msg_ids))

    async def aclose(self) -> None:
        try:
            await self._broker_pool.aclose()
        finally:
            to_close: MessagePublisherPort | None = None
            async with self._start_lock:
                self._closed = True
                if self._default_started:
                    self._default_started = False
                    to_close = self._default_publisher
            if to_close is not None:
                try:
                    await to_close.close()
                except Exception as exc:  # Shutdown cleanup must not mask prior errors
                    logger.exception(
                        "default_broker_publisher_close_failed",
                        error=scrub_string_value(str(exc)),
                    )


__all__ = [
    "DEFAULT_BROKER_UNCONFIGURED_CODE",
    "ConnectionBackedCommandMessagePublisher",
]
