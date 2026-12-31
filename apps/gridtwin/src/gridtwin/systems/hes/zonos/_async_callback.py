"""Async 202 Sync ACK + delayed HMAC-signed webhook callback scheduler for ZONOS HES simulator."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType

import httpx
import structlog

from energy.domain.models import ProfileCommandDestination
from gridtwin.systems.common.discovery_routes import BoundedRingBuffer
from security import HmacSha256Signer, scrub_string_value
from seedwork import JsonDict, utc_now

logger = structlog.get_logger(__name__)

PROFILE_OBIS_TO_SLUG: Mapping[str, str] = MappingProxyType(
    {
        "1-0:94.91.0*255": "instantaneous",
        "1-0:99.2.0*255": "daily_load",
        "1-0:99.1.0*255": "delta_load",
        "1-0:98.1.0*255": "billing",
    }
)
DEFAULT_CALLBACK_PROFILE_SLUG = "instantaneous"
_HTTP_TIMEOUT_SECONDS = 10.0


def resolve_callback_event_name(
    profile_obis_canonical: str,
    *,
    destination: ProfileCommandDestination = ProfileCommandDestination.METER,
) -> str:
    """Resolve canonical webhook event name for a (profile OBIS, destination) callback."""
    slug = PROFILE_OBIS_TO_SLUG.get(profile_obis_canonical, DEFAULT_CALLBACK_PROFILE_SLUG)
    dest = "hesdb" if destination is ProfileCommandDestination.HESDB else "meter"
    return f"profile.read.{slug}.{dest}.response"


class ZonosAsyncCallbackMode(StrEnum):
    """Execution mode for ZONOS live-meter profile read endpoint (``/api/meter/profiles/read``)."""

    SYNC = "SYNC"
    NORMAL = "NORMAL"
    DUPLICATE = "DUPLICATE"
    ERROR_CALLBACK = "ERROR_CALLBACK"
    DROP_FOR_EXPIRY = "DROP_FOR_EXPIRY"


@dataclass
class ZonosAsyncProfileConfig:
    """Mutable simulator configuration controlling live-meter 202 ACK & signed webhook callbacks."""

    mode: ZonosAsyncCallbackMode = ZonosAsyncCallbackMode.SYNC
    callback_url: str | None = None
    callback_secret: str | None = None
    delay_seconds: float = 0.4


@dataclass(frozen=True)
class ZonosCallbackDeliveryRecord:
    """Recorded outbound async profile webhook callback sent by ZONOS to Integrena."""

    hes_job_id: str
    event_name: str
    target_url: str
    http_status: int | None
    attempt_number: int
    error_detail: str | None = None


type CallbackSenderFn = Callable[[str, bytes, Mapping[str, str]], Awaitable[int]]


async def _default_http_sender(url: str, body_bytes: bytes, headers: Mapping[str, str]) -> int:
    async with httpx.AsyncClient(timeout=_HTTP_TIMEOUT_SECONDS) as client:
        resp = await client.post(url, content=body_bytes, headers=dict(headers))
        return resp.status_code


@dataclass
class ZonosAsyncCallbackScheduler:
    """Tracks delayed HMAC-signed webhook callbacks for ZONOS live-meter profile reads."""

    signer: HmacSha256Signer = field(default_factory=HmacSha256Signer)
    sender: CallbackSenderFn = _default_http_sender
    deliveries: BoundedRingBuffer[ZonosCallbackDeliveryRecord] = field(
        default_factory=BoundedRingBuffer
    )
    _tasks: set[asyncio.Task[None]] = field(default_factory=set)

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
        """Schedule delayed signed webhook callback(s) for one accepted profile read job."""
        if (
            config.mode in (ZonosAsyncCallbackMode.SYNC, ZonosAsyncCallbackMode.DROP_FOR_EXPIRY)
            or not config.callback_url
            or not config.callback_secret
        ):
            return None

        target_url = config.callback_url.strip()
        secret = config.callback_secret
        delay = max(0.0, min(config.delay_seconds, 30.0))
        mode = config.mode
        event_name = resolve_callback_event_name(profile_obis_canonical, destination=destination)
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
        body_bytes = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")
        deliver_count = 2 if mode is ZonosAsyncCallbackMode.DUPLICATE else 1

        async def _deliver() -> None:
            if delay > 0.0:
                await asyncio.sleep(delay)
            for attempt in range(1, deliver_count + 1):
                ts_unix = int(clock().astimezone(UTC).timestamp())
                sign_res = self.signer.sign(
                    secret=secret.encode("utf-8"),
                    payload=body_bytes,
                    timestamp_unix=ts_unix,
                )
                if sign_res.is_err:
                    self.deliveries.append(
                        ZonosCallbackDeliveryRecord(
                            hes_job_id=hes_job_id,
                            event_name=event_name,
                            target_url=target_url,
                            http_status=None,
                            attempt_number=attempt,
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
                            error_detail=err_txt[:200],
                        )
                    )
                if attempt < deliver_count:
                    await asyncio.sleep(0.15)

        task = asyncio.create_task(_deliver(), name=f"zonos-cb:{hes_job_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def cancel_pending(self) -> None:
        """Cancel and drain any pending delayed callback tasks cleanly during shutdown."""
        pending = tuple(self._tasks)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self._tasks.clear()


__all__ = [
    "DEFAULT_CALLBACK_PROFILE_SLUG",
    "PROFILE_OBIS_TO_SLUG",
    "CallbackSenderFn",
    "ZonosAsyncCallbackMode",
    "ZonosAsyncCallbackScheduler",
    "ZonosAsyncProfileConfig",
    "ZonosCallbackDeliveryRecord",
    "resolve_callback_event_name",
]
