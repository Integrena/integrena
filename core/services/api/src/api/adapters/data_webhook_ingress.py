"""Producer-only Kafka adapter for Layer-1 DATA webhook ingress (DataWebhookIngressPort)."""

from __future__ import annotations

import asyncio
import os
from collections.abc import Mapping

import structlog

from config import RuntimeEnvironment, RuntimeSettings
from pubsub import (
    KAFKA_APP_SLUG_HEADER,
    KAFKA_ENDPOINT_SLUG_HEADER,
    KAFKA_TENANT_ID_HEADER,
    KAFKA_TRACE_ID_HEADER,
    KafkaBrokerPlugin,
    MessagePublisherPort,
    PubSubEnvelope,
    build_kafka_security_config_from_env,
    data_webhook_ingress_topic_for,
)
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError
from webhooks import (
    DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
    DATA_WEBHOOK_EVENT_TYPE,
    DataWebhookEnvelope,
    DataWebhookIngressPort,
    DataWebhookReceipt,
)

logger = structlog.get_logger(__name__)

DEFAULT_PUBLISH_TIMEOUT_SECONDS = 2.0


class KafkaDataWebhookIngressAdapter(DataWebhookIngressPort):
    """Publishes untouched raw-byte DATA webhooks to Kafka with bounded backpressure."""

    def __init__(
        self,
        publisher: MessagePublisherPort,
        *,
        publish_timeout_seconds: float = DEFAULT_PUBLISH_TIMEOUT_SECONDS,
        default_topic: str | None = None,
        default_app_slug: str | None = None,
    ) -> None:
        self._publisher = publisher
        self._publish_timeout_seconds = max(0.05, float(publish_timeout_seconds))
        self._default_topic = default_topic.strip() if default_topic else None
        self._default_app_slug = default_app_slug.strip() if default_app_slug else None
        self._started = False
        self._start_lock = asyncio.Lock()

    @property
    def publisher(self) -> MessagePublisherPort:
        """Expose underlying producer-only publisher for shared API Kafka dispatch."""
        return self._publisher

    @classmethod
    def from_settings(
        cls,
        settings: RuntimeSettings,
        *,
        environ: Mapping[str, str] | None = None,
        publish_timeout_seconds: float = DEFAULT_PUBLISH_TIMEOUT_SECONDS,
    ) -> KafkaDataWebhookIngressAdapter | None:
        """Build a producer-only Kafka adapter from RuntimeSettings, or None when unconfigured."""
        bootstrap = settings.kafka_bootstrap_servers.strip()
        if not bootstrap:
            return None
        security = build_kafka_security_config_from_env(
            environ,
            is_local=settings.env is RuntimeEnvironment.LOCAL,
        )
        plugin = KafkaBrokerPlugin(
            bootstrap_servers=bootstrap,
            security=security,
            client_id=f"{settings.instance_id}-api-webhook-ingress-{os.getpid()}",
        )
        return cls(
            publisher=plugin.build_publisher(),
            publish_timeout_seconds=publish_timeout_seconds,
            default_app_slug=settings.mt_app_slug,
        )

    async def _ensure_started(self) -> None:
        if self._started:
            return
        async with self._start_lock:
            if self._started:
                return
            await asyncio.wait_for(
                self._publisher.start(),
                timeout=self._publish_timeout_seconds,
            )
            self._started = True

    async def enqueue_data_webhook(
        self,
        envelope: DataWebhookEnvelope,
    ) -> Result[DataWebhookReceipt, DomainError]:
        effective_app_slug = envelope.app_slug or self._default_app_slug
        topic = self._default_topic or data_webhook_ingress_topic_for(effective_app_slug)
        headers: dict[str, str] = {
            KAFKA_TRACE_ID_HEADER: envelope.trace_id,
            KAFKA_ENDPOINT_SLUG_HEADER: envelope.endpoint_slug,
        }
        if envelope.tenant_id is not None and envelope.tenant_id.strip():
            headers[KAFKA_TENANT_ID_HEADER] = envelope.tenant_id.strip()
        if effective_app_slug is not None and effective_app_slug.strip():
            headers[KAFKA_APP_SLUG_HEADER] = effective_app_slug.strip()

        wire_res = PubSubEnvelope.create(
            event_type=DATA_WEBHOOK_EVENT_TYPE,
            payload_bytes=envelope.to_wire_bytes(),
            partition_key=envelope.partition_key,
            correlation_id=envelope.correlation_id or envelope.trace_id,
            headers=headers,
            produced_at_utc=envelope.received_at_utc,
        )
        if wire_res.is_err:
            return Result.fail(wire_res.unwrap_err())

        try:
            await self._ensure_started()
            pub_res = await asyncio.wait_for(
                self._publisher.publish(f"kafka://{topic}", wire_res.unwrap()),
                timeout=self._publish_timeout_seconds,
            )
        except TimeoutError:
            logger.error(
                "data_webhook_kafka_publish_timed_out",
                topic=topic,
                trace_id=envelope.trace_id,
                endpoint_slug=envelope.endpoint_slug,
                timeout_seconds=self._publish_timeout_seconds,
            )
            return Result.fail(
                TransientError(
                    code=DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
                    message=(
                        f"Timed out after {self._publish_timeout_seconds:.1f}s publishing "
                        "DATA webhook payload to the ingress broker."
                    ),
                    retry_after_seconds=2,
                    remediation_hint="Retry webhook delivery with exponential backoff.",
                )
            )
        except (OSError, RuntimeError, ValueError) as exc:
            logger.exception(
                "data_webhook_kafka_publish_failed",
                topic=topic,
                trace_id=envelope.trace_id,
                endpoint_slug=envelope.endpoint_slug,
                error=scrub_string_value(str(exc)),
            )
            return Result.fail(
                TransientError(
                    code=DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
                    message="Ingress message broker is temporarily unavailable.",
                    retry_after_seconds=2,
                    remediation_hint="Verify Kafka/Redpanda broker health and retry delivery.",
                )
            )

        if pub_res.is_err:
            pub_err = pub_res.unwrap_err()
            logger.error(
                "data_webhook_kafka_publish_rejected",
                topic=topic,
                trace_id=envelope.trace_id,
                endpoint_slug=envelope.endpoint_slug,
                error_code=pub_err.code,
                error_message=scrub_string_value(pub_err.message),
            )
            return Result.fail(
                TransientError(
                    code=DATA_WEBHOOK_BROKER_UNAVAILABLE_CODE,
                    message="Ingress message broker temporarily rejected webhook delivery.",
                    retry_after_seconds=2,
                    remediation_hint="Retry webhook delivery after broker recovery.",
                )
            )

        receipt = pub_res.unwrap()
        return Result.ok(
            DataWebhookReceipt(
                trace_id=envelope.trace_id,
                topic=receipt.topic,
                partition=receipt.partition,
                offset=receipt.offset,
            )
        )

    async def aclose(self) -> None:
        """Flush buffered producer records and close the underlying Kafka client cleanly."""
        if not self._started:
            return
        try:
            await self._publisher.flush()
        finally:
            self._started = False
            await self._publisher.close()


__all__ = [
    "DEFAULT_PUBLISH_TIMEOUT_SECONDS",
    "KafkaDataWebhookIngressAdapter",
]
