"""Types, transport enums, and OBIS slug resolution for ZONOS async profile callbacks."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType

from energy.domain.models import ProfileCommandDestination

PROFILE_OBIS_TO_SLUG: Mapping[str, str] = MappingProxyType(
    {
        "1-0:94.91.0*255": "instantaneous",
        "1-0:99.2.0*255": "daily_load",
        "1-0:99.1.0*255": "delta_load",
        "1-0:98.1.0*255": "billing",
    }
)
DEFAULT_CALLBACK_PROFILE_SLUG = "instantaneous"
DEFAULT_KAFKA_INTEGRENA_TOPIC = "hes.profile_read.responses"
DEFAULT_KAFKA_EXTERNAL_HES_TOPIC = "hes.external.profile_read.responses"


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
    """Execution mode for ZONOS async profile read endpoints."""

    SYNC = "SYNC"
    NORMAL = "NORMAL"
    DUPLICATE = "DUPLICATE"
    ERROR_CALLBACK = "ERROR_CALLBACK"
    POISON_JSON = "POISON_JSON"
    DROP_FOR_EXPIRY = "DROP_FOR_EXPIRY"


class ZonosCallbackTransport(StrEnum):
    """Callback transport topology for ZONOS async profile reads."""

    WEBHOOK = "WEBHOOK"
    KAFKA_INTEGRENA = "KAFKA_INTEGRENA"
    KAFKA_EXTERNAL_HES = "KAFKA_EXTERNAL_HES"


@dataclass
class ZonosAsyncProfileConfig:
    """Mutable simulator config controlling 202 ACK & Webhook/Kafka async callbacks."""

    mode: ZonosAsyncCallbackMode = ZonosAsyncCallbackMode.SYNC
    transport: ZonosCallbackTransport = ZonosCallbackTransport.WEBHOOK
    callback_url: str | None = None
    callback_secret: str | None = None
    kafka_bootstrap_servers: str | None = None
    kafka_topic: str | None = None
    delay_seconds: float = 0.4


@dataclass(frozen=True)
class ZonosCallbackDeliveryRecord:
    """Recorded outbound async profile callback sent by ZONOS to Integrena or HES Kafka."""

    hes_job_id: str
    event_name: str
    target_url: str
    http_status: int | None
    attempt_number: int
    transport: ZonosCallbackTransport = ZonosCallbackTransport.WEBHOOK
    error_detail: str | None = None


type CallbackSenderFn = Callable[[str, bytes, Mapping[str, str]], Awaitable[int]]
type KafkaCallbackSenderFn = Callable[[str, str, str, bytes, str, datetime], Awaitable[str]]

__all__ = [
    "DEFAULT_CALLBACK_PROFILE_SLUG",
    "DEFAULT_KAFKA_EXTERNAL_HES_TOPIC",
    "DEFAULT_KAFKA_INTEGRENA_TOPIC",
    "PROFILE_OBIS_TO_SLUG",
    "CallbackSenderFn",
    "KafkaCallbackSenderFn",
    "ZonosAsyncCallbackMode",
    "ZonosAsyncProfileConfig",
    "ZonosCallbackDeliveryRecord",
    "ZonosCallbackTransport",
    "resolve_callback_event_name",
]
