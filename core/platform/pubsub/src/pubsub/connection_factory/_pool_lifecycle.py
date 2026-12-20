"""Cancellation-safe publisher lifecycle helpers for ConnectionBrokerPool."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass

import structlog
from confluent_kafka import KafkaException

from pubsub.connection_factory._builders import BrokerConnectionProfile
from pubsub.ports import MessagePublisherPort
from security import scrub_string_value
from seedwork import DomainError, Result, TransientError, ValidationError

logger = structlog.get_logger(__name__)


@dataclass
class PooledPublisherEntry:
    """Mutable ref-counted cache entry tracked by ConnectionBrokerPool."""

    connection_id: str
    config_fingerprint: str
    publisher: MessagePublisherPort
    in_flight: int = 0
    retired: bool = False
    closed: bool = False


async def safe_close_publisher(publisher: MessagePublisherPort, *, connection_id: str) -> None:
    """Close one publisher without propagating cleanup failures to callers."""
    try:
        await publisher.close()
    except Exception as exc:  # noqa: BLE001  # Cleanup boundary must never mask caller outcome
        logger.error(
            "broker_pool_publisher_close_failed",
            connection_id=connection_id,
            error=scrub_string_value(str(exc)),
        )


async def safe_close_all_entries(entries: Sequence[PooledPublisherEntry]) -> None:
    """Close retired publisher handles concurrently under shield so cancellation cannot leak them."""
    if not entries:
        return
    tasks = [
        asyncio.create_task(
            safe_close_publisher(entry.publisher, connection_id=entry.connection_id)
        )
        for entry in entries
    ]
    await asyncio.shield(asyncio.gather(*tasks, return_exceptions=True))


async def start_publisher_safely(
    publisher: MessagePublisherPort,
    *,
    profile: BrokerConnectionProfile,
) -> Result[MessagePublisherPort, DomainError]:
    """Start a newly built publisher with structured error mapping and leak-free cleanup."""
    try:
        await publisher.start()
    except ValueError as exc:
        safe_err = scrub_string_value(str(exc))
        logger.error(
            "broker_pool_publisher_config_invalid",
            connection_id=profile.connection_id,
            scheme=profile.scheme,
            error=safe_err,
        )
        await asyncio.shield(safe_close_publisher(publisher, connection_id=profile.connection_id))
        return Result.fail(
            ValidationError(
                code="INVALID_BROKER_CONFIG",
                message=(
                    f"Invalid {profile.scheme} configuration for "
                    f"'{profile.connection_id}': {safe_err}"
                ),
                remediation_hint="Verify external broker endpoints, TLS bundle, and SASL config.",
            )
        )
    except (KafkaException, OSError, TimeoutError, RuntimeError) as exc:
        safe_err = scrub_string_value(str(exc))
        logger.error(
            "broker_pool_publisher_start_failed",
            connection_id=profile.connection_id,
            scheme=profile.scheme,
            error=safe_err,
        )
        await asyncio.shield(safe_close_publisher(publisher, connection_id=profile.connection_id))
        return Result.fail(
            TransientError(
                code="BROKER_PUBLISHER_START_FAILED",
                message=(
                    f"Failed to start {profile.scheme} publisher for "
                    f"'{profile.connection_id}': {safe_err}"
                ),
                remediation_hint=(
                    "Verify external broker connectivity, TLS bundle, and SASL credentials."
                ),
            )
        )
    except BaseException:
        await asyncio.shield(safe_close_publisher(publisher, connection_id=profile.connection_id))
        raise
    return Result.ok(publisher)
