"""Async 202 Sync ACK + delayed Webhook / Kafka callback scheduler for ZONOS HES simulator."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

import httpx
import structlog

from energy.domain.models import ProfileCommandDestination
from gridtwin.systems.common.discovery_routes import BoundedRingBuffer
from gridtwin.systems.hes.zonos._async_callback_types import (
    DEFAULT_CALLBACK_PROFILE_SLUG,
    DEFAULT_KAFKA_EXTERNAL_HES_TOPIC,
    DEFAULT_KAFKA_INTEGRENA_TOPIC,
    PROFILE_OBIS_TO_SLUG,
    CallbackSenderFn,
    KafkaCallbackSenderFn,
    ZonosAsyncCallbackMode,
    ZonosAsyncProfileConfig,
    ZonosCallbackDeliveryRecord,
    ZonosCallbackTransport,
    resolve_callback_event_name,
)
from pubsub import KafkaMessagePublisher, KafkaProducerConfig, PubSubEnvelope
from security import HmacSha256Signer, scrub_string_value
from seedwork import JsonDict, utc_now

logger = structlog.get_logger(__name__)

_HTTP_TIMEOUT_SECONDS = 10.0
_POISON_CALLBACK_BYTES = b'{"hesJobId":"poison-broken-json", "envelopes": ['


async def _default_http_sender(url: str, body_bytes: bytes, headers: Mapping[str, str]) -> int:
    async with httpx.AsyncClient(timeout=_HTTP_TIMEOUT_SECONDS) as client:
        resp = await client.post(url, content=body_bytes, headers=dict(headers))
        return resp.status_code


@dataclass
class ZonosAsyncCallbackScheduler:
    """Tracks delayed Webhook (HMAC) and Kafka (Scenario 1 & 2) callbacks for ZONOS."""

    signer: HmacSha256Signer = field(default_factory=HmacSha256Signer)
    sender: CallbackSenderFn = _default_http_sender
    kafka_sender: KafkaCallbackSenderFn | None = None
    deliveries: BoundedRingBuffer[ZonosCallbackDeliveryRecord] = field(
        default_factory=BoundedRingBuffer
    )
    _tasks: set[asyncio.Task[None]] = field(default_factory=set)
    _kafka_publishers: dict[str, KafkaMessagePublisher] = field(default_factory=dict)

    async def _send_kafka(
        self,
        bootstrap_servers: str,
        topic: str,
        key: str,
        payload_bytes: bytes,
        event_name: str,
        now_utc: datetime,
    ) -> str:
        if self.kafka_sender is not None:
            return await self.kafka_sender(
                bootstrap_servers, topic, key, payload_bytes, event_name, now_utc
            )
        pub = self._kafka_publishers.get(bootstrap_servers)
        if pub is None:
            pub = KafkaMessagePublisher(
                KafkaProducerConfig(
                    bootstrap_servers=bootstrap_servers,
                    client_id="gridtwin-zonos-callbacks",
                )
            )
            await pub.start()
            self._kafka_publishers[bootstrap_servers] = pub
        env_res = PubSubEnvelope.create(
            event_type=event_name,
            payload_bytes=payload_bytes,
            partition_key=key,
            correlation_id=key,
            produced_at_utc=now_utc,
        )
        if env_res.is_err:
            raise ValueError(env_res.unwrap_err().message)
        pub_res = await pub.publish(f"kafka://{topic}", env_res.unwrap())
        if pub_res.is_err:
            raise RuntimeError(pub_res.unwrap_err().message)
        rec = pub_res.unwrap()
        return f"kafka://{rec.topic}/{rec.partition}@{rec.offset}"

    def _build_body_bytes(
        self, *, mode: ZonosAsyncCallbackMode, hes_job_id: str, captures: list[JsonDict]
    ) -> bytes:
        if mode is ZonosAsyncCallbackMode.POISON_JSON:
            return _POISON_CALLBACK_BYTES
        payload_obj: dict[str, object] = (
            {
                "hesJobId": hes_job_id,
                "vendor": "zonos",
                "errorMessage": f"Simulated HES meter timeout for job {hes_job_id}.",
            }
            if mode is ZonosAsyncCallbackMode.ERROR_CALLBACK
            else {
                "hesJobId": hes_job_id,
                "vendor": "zonos",
                "envelopes": [{"success": True, "value": captures}],
            }
        )
        return json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")

    def schedule(
        self,
        *,
        config: ZonosAsyncProfileConfig,
        hes_job_id: str,
        profile_obis_canonical: str,
        captures: list[JsonDict],
        destination: ProfileCommandDestination = ProfileCommandDestination.METER,
        clock: Callable[[], datetime] = utc_now,
    ) -> asyncio.Task[None] | None:
        """Schedule delayed Webhook or Kafka callback(s) for one accepted profile read job."""
        if config.mode in (ZonosAsyncCallbackMode.SYNC, ZonosAsyncCallbackMode.DROP_FOR_EXPIRY):
            return None
        transport = config.transport
        is_kafka = transport in (
            ZonosCallbackTransport.KAFKA_INTEGRENA,
            ZonosCallbackTransport.KAFKA_EXTERNAL_HES,
        )
        if is_kafka:
            bootstrap = (config.kafka_bootstrap_servers or "").strip()
            if not bootstrap:
                return None
            default_topic = (
                DEFAULT_KAFKA_EXTERNAL_HES_TOPIC
                if transport is ZonosCallbackTransport.KAFKA_EXTERNAL_HES
                else DEFAULT_KAFKA_INTEGRENA_TOPIC
            )
            topic = (config.kafka_topic or "").strip() or default_topic
            target_url = f"kafka://{bootstrap}/{topic}"
            secret = ""
        else:
            if not config.callback_url or not config.callback_secret:
                return None
            bootstrap, topic = "", ""
            target_url = config.callback_url.strip()
            secret = config.callback_secret

        delay = max(0.0, min(config.delay_seconds, 30.0))
        mode = config.mode
        event_name = resolve_callback_event_name(profile_obis_canonical, destination=destination)
        body_bytes = self._build_body_bytes(mode=mode, hes_job_id=hes_job_id, captures=captures)
        deliver_count = 2 if mode is ZonosAsyncCallbackMode.DUPLICATE else 1

        async def _deliver() -> None:
            if delay > 0.0:
                await asyncio.sleep(delay)
            for attempt in range(1, deliver_count + 1):
                now_utc = clock().astimezone(UTC)
                if is_kafka:
                    try:
                        ref = await self._send_kafka(
                            bootstrap, topic, hes_job_id, body_bytes, event_name, now_utc
                        )
                        self.deliveries.append(
                            ZonosCallbackDeliveryRecord(
                                hes_job_id=hes_job_id,
                                event_name=event_name,
                                target_url=ref,
                                http_status=200,
                                attempt_number=attempt,
                                transport=transport,
                            )
                        )
                    except (OSError, RuntimeError, ValueError, TimeoutError) as exc:
                        err_txt = scrub_string_value(str(exc))
                        logger.error(
                            "zonos_async_kafka_callback_failed",
                            hes_job_id=hes_job_id,
                            topic=topic,
                            error=err_txt,
                        )
                        self.deliveries.append(
                            ZonosCallbackDeliveryRecord(
                                hes_job_id=hes_job_id,
                                event_name=event_name,
                                target_url=target_url,
                                http_status=None,
                                attempt_number=attempt,
                                transport=transport,
                                error_detail=err_txt[:200],
                            )
                        )
                else:
                    await self._deliver_webhook_attempt(
                        hes_job_id=hes_job_id,
                        event_name=event_name,
                        target_url=target_url,
                        secret=secret,
                        body_bytes=body_bytes,
                        attempt=attempt,
                        now_utc=now_utc,
                    )
                if attempt < deliver_count:
                    await asyncio.sleep(0.15)

        task = asyncio.create_task(_deliver(), name=f"zonos-cb:{hes_job_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def _deliver_webhook_attempt(
        self,
        *,
        hes_job_id: str,
        event_name: str,
        target_url: str,
        secret: str,
        body_bytes: bytes,
        attempt: int,
        now_utc: datetime,
    ) -> None:
        ts_unix = int(now_utc.timestamp())
        sign_res = self.signer.sign(
            secret=secret.encode("utf-8"), payload=body_bytes, timestamp_unix=ts_unix
        )
        if sign_res.is_err:
            self.deliveries.append(
                ZonosCallbackDeliveryRecord(
                    hes_job_id=hes_job_id,
                    event_name=event_name,
                    target_url=target_url,
                    http_status=None,
                    attempt_number=attempt,
                    transport=ZonosCallbackTransport.WEBHOOK,
                    error_detail=sign_res.unwrap_err().code,
                )
            )
            return
        headers = {
            "Content-Type": "application/json",
            "X-Event-Type": event_name,
            "X-Integrena-Timestamp": str(ts_unix),
            "X-Integrena-Signature": f"sha256={sign_res.unwrap()}",
            "X-Correlation-Id": hes_job_id,
            "X-Idempotency-Key": f"{hes_job_id}:attempt-{attempt}",
        }
        try:
            status_code = await self.sender(target_url, body_bytes, headers)
            self.deliveries.append(
                ZonosCallbackDeliveryRecord(
                    hes_job_id=hes_job_id,
                    event_name=event_name,
                    target_url=target_url,
                    http_status=status_code,
                    attempt_number=attempt,
                    transport=ZonosCallbackTransport.WEBHOOK,
                )
            )
        except (httpx.HTTPError, OSError, TimeoutError) as exc:
            err_txt = scrub_string_value(str(exc))
            logger.error(
                "zonos_async_callback_delivery_failed",
                hes_job_id=hes_job_id,
                attempt=attempt,
                error=err_txt,
            )
            self.deliveries.append(
                ZonosCallbackDeliveryRecord(
                    hes_job_id=hes_job_id,
                    event_name=event_name,
                    target_url=target_url,
                    http_status=None,
                    attempt_number=attempt,
                    transport=ZonosCallbackTransport.WEBHOOK,
                    error_detail=err_txt[:200],
                )
            )

    async def cancel_pending(self) -> None:
        """Cancel pending delayed callback tasks and close cached Kafka publishers."""
        pending = tuple(self._tasks)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()
        for pub in tuple(self._kafka_publishers.values()):
            await pub.close()
        self._kafka_publishers.clear()


__all__ = [
    "DEFAULT_CALLBACK_PROFILE_SLUG",
    "DEFAULT_KAFKA_EXTERNAL_HES_TOPIC",
    "DEFAULT_KAFKA_INTEGRENA_TOPIC",
    "PROFILE_OBIS_TO_SLUG",
    "CallbackSenderFn",
    "KafkaCallbackSenderFn",
    "ZonosAsyncCallbackMode",
    "ZonosAsyncCallbackScheduler",
    "ZonosAsyncProfileConfig",
    "ZonosCallbackDeliveryRecord",
    "ZonosCallbackTransport",
    "resolve_callback_event_name",
]
