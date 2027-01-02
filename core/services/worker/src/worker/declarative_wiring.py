"""Declarative manifest egress queue discovery and Layer-1 stream correlation auto-wiring."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path
from types import MappingProxyType

import httpx
import structlog

from connections import ConnectionRepositoryPort, ConnectionStatus
from correlation import CorrelationRepositoryPort, PlatformStreamCorrelationResolver
from database import SessionProviderPort
from notification import (
    CompileNotificationUseCase,
    DeliverNotificationChannelUseCase,
    Jinja2TemplateRenderer,
    NotificationActivities,
    NotificationRetentionService,
    SqlAlchemyNotificationUnitOfWork,
    build_default_channel_strategies,
)
from runtime import ModuleManifest
from secret_store import SecretProviderPort
from security import SsrfPolicy, scrub_string_value
from security.http_ssrf import build_ssrf_pinned_http_client
from temporal import StreamCorrelationResolverPort, StreamDispatchMode, egress_task_queue

logger = structlog.get_logger(__name__)


def build_notification_worker_runtime(
    *,
    db_provider: SessionProviderPort,
    secret_provider: SecretProviderPort | None,
    ssrf_policy: SsrfPolicy,
) -> tuple[httpx.AsyncClient, NotificationActivities, NotificationRetentionService]:
    """Assemble platform notification HTTP client, activities, and retention service."""
    http_client = build_ssrf_pinned_http_client(ssrf_policy=ssrf_policy, timeout_seconds=10.0)
    renderer = Jinja2TemplateRenderer()
    uow_factory = partial(SqlAlchemyNotificationUnitOfWork, db_provider)
    activities = NotificationActivities(
        compile_use_case=CompileNotificationUseCase(uow_factory=uow_factory, renderer=renderer),
        deliver_use_case=DeliverNotificationChannelUseCase(
            uow_factory=uow_factory,
            strategies=build_default_channel_strategies(
                secret_provider=secret_provider,
                ssrf_policy=ssrf_policy,
                http_client=http_client,
            ),
            text_scrubber=renderer.scrub_text,
        ),
    )
    return http_client, activities, NotificationRetentionService(uow_factory=uow_factory)


def _parse_positive_rps(raw_rps: object, *, label: str) -> float:
    if (
        isinstance(raw_rps, bool)
        or not isinstance(raw_rps, int | float)
        or not math.isfinite(float(raw_rps))
        or float(raw_rps) <= 0.0
    ):
        raise ValueError(f"Connector manifest '{label}.max_rps' must be a finite number > 0.")
    return float(raw_rps)


def validate_generic_manifest_egress_json(manifest_path: Path) -> dict[str, object]:
    """Validate industry-agnostic JSON structure & egress rate limits for a connector manifest."""
    parsed: object = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(parsed, dict):
        raise ValueError("Connector manifest root must be a JSON object.")
    for section_name, raw_section in parsed.items():
        if raw_section is None:
            continue
        if not isinstance(raw_section, dict):
            raise ValueError(f"Connector manifest '{section_name}' section must be a JSON object.")
        for raw_slug, raw_cfg in raw_section.items():
            if not isinstance(raw_cfg, dict):
                raise ValueError(
                    f"Connector manifest '{section_name}.{raw_slug}' must be a JSON object."
                )
            raw_rps = raw_cfg.get("max_rps")
            if raw_rps is not None:
                _parse_positive_rps(raw_rps, label=f"{section_name}.{raw_slug}")
    return {str(k): v for k, v in parsed.items()}


def load_generic_manifest_egress(
    manifest_path: Path | None,
    manifests: Sequence[ModuleManifest],
) -> tuple[tuple[str, ...], Mapping[str, float]]:
    """Extract egress queue slugs (for manifest egress categories) & RPS limits generically."""
    if manifest_path is None:
        return (), MappingProxyType({})
    parsed = validate_generic_manifest_egress_json(manifest_path)
    egress_categories: set[str] = set()
    for manifest in manifests:
        egress_categories.update(manifest.egress_connection_categories)
    static_slugs: set[str] = set()
    rate_limits: dict[str, float] = {}
    for section_name, raw_section in parsed.items():
        if not isinstance(raw_section, dict):
            continue
        is_egress_category = section_name.strip().upper() in egress_categories
        for raw_slug, raw_cfg in raw_section.items():
            if not isinstance(raw_cfg, dict):
                continue
            clean_slug = str(raw_slug).strip().lower()
            if not clean_slug:
                continue
            if is_egress_category:
                egress_task_queue(clean_slug)
                static_slugs.add(clean_slug)
            raw_rps = raw_cfg.get("max_rps")
            if raw_rps is not None:
                egress_task_queue(clean_slug)
                rate_limits[clean_slug] = _parse_positive_rps(
                    raw_rps, label=f"{section_name}.{clean_slug}"
                )
    return tuple(sorted(static_slugs)), MappingProxyType(rate_limits)


async def discover_manifest_egress_slugs(
    manifests: Sequence[ModuleManifest],
    connection_repo: ConnectionRepositoryPort,
) -> tuple[str, ...]:
    """Discover validated egress queue slugs for active connections matching manifest categories."""
    egress_categories: set[str] = set()
    for manifest in manifests:
        egress_categories.update(manifest.egress_connection_categories)
    if not egress_categories:
        return ()
    slugs: set[str] = set()
    all_conns = await connection_repo.list_connections()
    for conn in all_conns:
        if (
            conn.status is not ConnectionStatus.ACTIVE
            or conn.category.strip().upper() not in egress_categories
        ):
            continue
        candidate = conn.vendor.strip().lower()
        if not candidate:
            continue
        try:
            egress_task_queue(candidate)
        except ValueError as exc:
            logger.error(
                "worker_manifest_egress_slug_invalid_skipped",
                connection_id=conn.id,
                connection_slug=conn.slug,
                vendor=conn.vendor,
                error=scrub_string_value(str(exc)),
            )
            continue
        slugs.add(candidate)
    return tuple(sorted(slugs))


def auto_bind_stream_correlation_resolvers(
    manifests: Sequence[ModuleManifest],
    correlation_repo: CorrelationRepositoryPort | None,
) -> Mapping[str, StreamCorrelationResolverPort]:
    """Bind generic Layer-1 PlatformStreamCorrelationResolver for every SIGNAL_WORKFLOW trigger."""
    merged: dict[str, StreamCorrelationResolverPort] = {}
    if correlation_repo is not None:
        for manifest in manifests:
            for trigger in manifest.stream_triggers:
                if trigger.dispatch_mode is not StreamDispatchMode.SIGNAL_WORKFLOW:
                    continue
                clean_trigger = trigger.trigger_name.strip().lower()
                if clean_trigger in merged:
                    raise ValueError(
                        f"Duplicate stream correlation trigger '{clean_trigger}' across manifests."
                    )
                merged[clean_trigger] = PlatformStreamCorrelationResolver(
                    correlation_repo,
                    module_name=manifest.name,
                    fallback_key_paths=trigger.fallback_correlation_key_paths,
                    vendor_key_path=trigger.vendor_key_path,
                )
    return MappingProxyType(merged)


__all__ = [
    "auto_bind_stream_correlation_resolvers",
    "build_notification_worker_runtime",
    "discover_manifest_egress_slugs",
    "load_generic_manifest_egress",
    "validate_generic_manifest_egress_json",
]
