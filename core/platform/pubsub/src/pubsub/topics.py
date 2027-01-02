"""Strict broker-agnostic topic-identifier, canonical data-ingress, and DLQ-naming utilities."""

from __future__ import annotations

import re

_TOPIC_NAME_RE = re.compile(r"\A[A-Za-z0-9._-]{1,249}\Z")
_ENTITY_KEY_RE = re.compile(r"\A[a-z][a-z0-9_-]{0,63}\Z")

DATA_WEBHOOK_INGRESS_TOPIC = "integrena.webhooks.data.ingress"
AUDIT_PAYLOADS_TOPIC = "integrena.audit.payloads"


def validate_topic_name(topic: str) -> str:
    """Validate a broker-agnostic topic/queue name against injection and Kafka limits."""
    cleaned = topic.strip()
    if not cleaned or cleaned in (".", "..") or _TOPIC_NAME_RE.fullmatch(cleaned) is None:
        raise ValueError(
            f"Invalid topic name '{topic}': must match [A-Za-z0-9._-]{{1,249}} and not be '.' or '..'."
        )
    return cleaned


def dlq_topic_for(topic: str) -> str:
    """Derive the deterministic Dead-Letter Queue topic name for a source topic."""
    cleaned = validate_topic_name(topic)
    if cleaned.endswith(".dlq"):
        return cleaned
    return validate_topic_name(f"{cleaned}.dlq")


def data_webhook_ingress_topic_for(app_slug: str | None = None) -> str:
    """Derive the canonical Kafka DATA webhook ingress topic, scoped by ``app_slug`` in multi-app cells."""
    if app_slug is None:
        return DATA_WEBHOOK_INGRESS_TOPIC
    cleaned = app_slug.strip().lower()
    if not cleaned or cleaned == "platform":
        return DATA_WEBHOOK_INGRESS_TOPIC
    if _ENTITY_KEY_RE.fullmatch(cleaned) is None:
        raise ValueError(
            f"Invalid app_slug '{app_slug}': expected lowercase [a-z][a-z0-9_-]{{0,63}}."
        )
    return validate_topic_name(f"{DATA_WEBHOOK_INGRESS_TOPIC}.{cleaned}")


def data_ingress_topic_for(entity_key: str) -> str:
    """Derive a deterministic Kafka data-ingress topic for a canonical entity key."""
    cleaned = entity_key.strip().lower()
    if not cleaned or _ENTITY_KEY_RE.fullmatch(cleaned) is None:
        raise ValueError(
            f"Invalid entity_key '{entity_key}': expected lowercase [a-z][a-z0-9_-]{{0,63}}."
        )
    return validate_topic_name(f"integrena.data.ingress.{cleaned}")


def audit_payloads_topic_for(app_slug: str | None = None) -> str:
    """Derive the canonical internal audit tap topic, scoped by ``app_slug`` in multi-app cells."""
    if app_slug is None:
        return AUDIT_PAYLOADS_TOPIC
    cleaned = app_slug.strip().lower()
    if not cleaned or cleaned == "platform":
        return AUDIT_PAYLOADS_TOPIC
    if _ENTITY_KEY_RE.fullmatch(cleaned) is None:
        raise ValueError(
            f"Invalid app_slug '{app_slug}': expected lowercase [a-z][a-z0-9_-]{{0,63}}."
        )
    return validate_topic_name(f"{AUDIT_PAYLOADS_TOPIC}.{cleaned}")


__all__ = [
    "AUDIT_PAYLOADS_TOPIC",
    "DATA_WEBHOOK_INGRESS_TOPIC",
    "audit_payloads_topic_for",
    "data_ingress_topic_for",
    "data_webhook_ingress_topic_for",
    "dlq_topic_for",
    "validate_topic_name",
]
