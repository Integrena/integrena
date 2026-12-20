"""Pure input sanitization, key stripping, error extraction, and safe deep-link resolution."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from urllib.parse import quote

import structlog

from notification.domain import AlertCategory, NotificationSeverity
from security import normalize_key_name, scrub_json_dict, scrub_string_value
from seedwork import DomainError, JsonDict, JsonValue

logger = structlog.get_logger(__name__)

type BusinessDetailValue = str | int | float | bool | None

_MAX_EVENT_TYPE_LEN = 128
_MAX_TITLE_LEN = 256
_MAX_MESSAGE_LEN = 4000
_MAX_DETAIL_KEYS = 32
_MAX_DETAIL_STR_LEN = 512
_PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z0-9_]+)\}")
_ERROR_KEY_NAMES: frozenset[str] = frozenset(
    {"error_code", "error_category", "error_type", "error_message"}
)
_RESERVED_PLATFORM_KEYS: frozenset[str] = frozenset(
    {
        "tenant_id",
        "x_tenant_id",
        "scope_id",
        "workflow_id",
        "run_id",
        "task_queue",
        "namespace",
        "worker_identity",
        "database_url",
        "dsn",
        "authorization",
        "cookie",
        "set_cookie",
    }
)


@dataclass(frozen=True)
class CapturedNotification:
    """Sanitized business-only notification recorded by ``capture_notifications()`` in tests."""

    event_type: str
    title: str
    message: str
    severity: NotificationSeverity
    category: AlertCategory
    details: Mapping[str, BusinessDetailValue]


@dataclass(frozen=True)
class PreparedAlert:
    """Validated, scrubbed, platform-key-free alert payload ready for internal dispatch."""

    event_type: str
    title: str
    message: str
    severity: NotificationSeverity
    category: AlertCategory
    details: Mapping[str, BusinessDetailValue]
    error_code: str | None


def max_event_type_length() -> int:
    return _MAX_EVENT_TYPE_LEN


def sanitize_scalar(value: object) -> tuple[bool, BusinessDetailValue]:
    if value is None or isinstance(value, (bool, int)):
        return True, value
    if isinstance(value, float):
        return (True, value) if math.isfinite(value) else (False, None)
    if isinstance(value, str):
        return True, scrub_string_value(value)[:_MAX_DETAIL_STR_LEN]
    return False, None


def _strip_empty_query(template: str) -> str:
    base, raw_query = template.split("?", 1)
    kept = [part for part in raw_query.split("&") if "{" not in part and part]
    return f"{base}?{'&'.join(kept)}" if kept else base


def resolve_deep_link(
    event_type: str,
    details: Mapping[str, BusinessDetailValue],
    templates: Mapping[str, str],
) -> str | None:
    """Expand declarative relative '/...' link templates safely without exposing URLs to callers."""
    template = templates.get(event_type)
    if not template or not template.startswith("/") or template.startswith("//"):
        return None
    if "://" in template:
        return None
    missing = False

    def _replace(match: re.Match[str]) -> str:
        nonlocal missing
        raw = details.get(match.group(1))
        text = str(raw).strip() if raw is not None else ""
        if not text:
            missing = True
            return ""
        return quote(text, safe="")

    resolved = _PLACEHOLDER_RE.sub(_replace, template)
    if missing:
        return template.split("?", 1)[0] if "?" not in template else _strip_empty_query(template)
    return resolved


def _extract_error_fields(
    error: DomainError | BaseException | None,
) -> tuple[str | None, dict[str, BusinessDetailValue]]:
    if isinstance(error, DomainError):
        return error.code, {
            "error_code": scrub_string_value(error.code)[:_MAX_DETAIL_STR_LEN],
            "error_category": error.category.value,
            "error_message": scrub_string_value(error.message)[:_MAX_DETAIL_STR_LEN],
        }
    if error is not None:
        err_type = type(error).__name__
        return err_type, {
            "error_type": err_type,
            "error_message": scrub_string_value(str(error))[:_MAX_DETAIL_STR_LEN],
        }
    return None, {}


def prepare_alert(
    *,
    event_type: str,
    title: str,
    message: str,
    severity: NotificationSeverity,
    category: AlertCategory,
    error: DomainError | BaseException | None,
    details: Mapping[str, BusinessDetailValue] | None,
) -> PreparedAlert:
    clean_event = event_type.strip()
    clean_title = scrub_string_value(title.strip())[:_MAX_TITLE_LEN]
    clean_message = scrub_string_value(message.strip())[:_MAX_MESSAGE_LEN]
    if not clean_event or not clean_title or not clean_message:
        raise ValueError("notify() requires non-empty event_type, title, and message.")
    if len(clean_event) > _MAX_EVENT_TYPE_LEN:
        raise ValueError(f"notify() event_type must be <= {_MAX_EVENT_TYPE_LEN} characters.")

    extracted_error_code, error_fields = _extract_error_fields(error)
    max_user_keys = _MAX_DETAIL_KEYS - len(error_fields)
    raw_details: dict[str, JsonValue] = {}
    truncated_count = 0

    if details is not None:
        for raw_key, raw_val in details.items():
            key = str(raw_key).strip()
            if not key:
                continue
            normalized_key = normalize_key_name(key)
            if normalized_key in _RESERVED_PLATFORM_KEYS:
                logger.warning(
                    "notification_reserved_detail_key_stripped",
                    event_type=clean_event,
                    stripped_key=normalized_key,
                )
                continue
            if error_fields and normalized_key in _ERROR_KEY_NAMES:
                continue
            is_scalar, clean_val = sanitize_scalar(raw_val)
            if not is_scalar:
                logger.warning(
                    "notification_non_scalar_detail_dropped",
                    event_type=clean_event,
                    dropped_key=normalized_key,
                )
                continue
            if len(raw_details) >= max_user_keys:
                truncated_count += 1
                continue
            raw_details[key] = clean_val

    if truncated_count > 0:
        logger.warning(
            "notification_detail_keys_truncated",
            event_type=clean_event,
            truncated_count=truncated_count,
            max_keys=_MAX_DETAIL_KEYS,
        )
    for err_key, err_val in error_fields.items():
        raw_details[err_key] = err_val

    scrubbed: JsonDict = scrub_json_dict(raw_details)
    safe_details: dict[str, BusinessDetailValue] = {}
    for k, v in scrubbed.items():
        is_scalar, clean_v = sanitize_scalar(v)
        if is_scalar:
            safe_details[k] = clean_v
    return PreparedAlert(
        event_type=clean_event,
        title=clean_title,
        message=clean_message,
        severity=severity,
        category=category,
        details=MappingProxyType(safe_details),
        error_code=extracted_error_code,
    )


def compute_internal_dedup_key(alert: PreparedAlert) -> str:
    payload = {
        "event_type": alert.event_type,
        "error_code": alert.error_code,
        "title": alert.title,
        "details": dict(alert.details),
    }
    digest = hashlib.sha256(
        json.dumps(payload, separators=(",", ":"), sort_keys=True, allow_nan=False).encode("utf-8")
    ).hexdigest()[:24]
    return f"auto:{digest}"
