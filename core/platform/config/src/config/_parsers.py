"""Pure environment-variable parsing helpers for Integrena RuntimeSettings."""

from __future__ import annotations

import re
from collections.abc import Mapping

DEFAULT_ENABLED_MODULES: tuple[str, ...] = ()
DEFAULT_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES: int = 16
DEFAULT_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES: int = 32
DEFAULT_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES: int = 4
DEFAULT_VEE_MAX_DECODED_TABLE_BYTES: int = 268_435_456  # 256 MiB
DEFAULT_DB_POOL_SIZE: int = 10
DEFAULT_DB_MAX_OVERFLOW: int = 20
DEFAULT_DB_POOL_RECYCLE_SECONDS: int = 1800
DEFAULT_DB_POOL_TIMEOUT_SECONDS: int = 30
DEFAULT_DB_COMMAND_TIMEOUT_SECONDS: int = 30

ENV_DATABASE_URL: str = "INTEGRENA_DATABASE_URL"
ENV_TENANCY_MODE: str = "INTEGRENA_TENANCY_MODE"
ENV_DB_POOL_SIZE: str = "INTEGRENA_DB_POOL_SIZE"
ENV_DB_MAX_OVERFLOW: str = "INTEGRENA_DB_MAX_OVERFLOW"
ENV_DB_POOL_RECYCLE_SECONDS: str = "INTEGRENA_DB_POOL_RECYCLE_SECONDS"
ENV_DB_POOL_TIMEOUT_SECONDS: str = "INTEGRENA_DB_POOL_TIMEOUT_SECONDS"
ENV_DB_COMMAND_TIMEOUT_SECONDS: str = "INTEGRENA_DB_COMMAND_TIMEOUT_SECONDS"
ENV_DB_STATEMENT_CACHE_SIZE: str = "INTEGRENA_DB_STATEMENT_CACHE_SIZE"

INSTANCE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_MODULE_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]{0,63}$")


def require_env(
    environ: Mapping[str, str],
    key: str,
    *,
    local_default: str,
    is_local: bool,
) -> str:
    raw = environ.get(key, "").strip()
    if raw:
        return raw
    if is_local:
        return local_default
    raise ValueError(f"Missing required environment variable '{key}' for non-local environment.")


def parse_csv_tuple(raw: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def parse_enabled_modules(environ: Mapping[str, str]) -> tuple[str, ...]:
    if "INTEGRENA_ENABLED_MODULES" not in environ:
        return DEFAULT_ENABLED_MODULES
    raw = environ["INTEGRENA_ENABLED_MODULES"].strip()
    if not raw:
        return ()
    seen: set[str] = set()
    modules: list[str] = []
    for token in raw.split(","):
        cleaned = token.strip().lower()
        if not cleaned:
            raise ValueError(
                "INTEGRENA_ENABLED_MODULES must not contain empty comma-separated entries."
            )
        if not _MODULE_NAME_RE.fullmatch(cleaned):
            raise ValueError(
                f"Invalid module name {token!r} in INTEGRENA_ENABLED_MODULES. "
                "Expected lowercase identifier matching ^[a-z][a-z0-9_-]{0,63}$."
            )
        if cleaned in seen:
            raise ValueError(f"Duplicate module name {cleaned!r} in INTEGRENA_ENABLED_MODULES.")
        seen.add(cleaned)
        modules.append(cleaned)
    return tuple(modules)


def parse_positive_int(
    environ: Mapping[str, str],
    key: str,
    *,
    default: int,
) -> int:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    clean = raw.strip()
    try:
        parsed = int(clean)
    except ValueError as exc:
        raise ValueError(f"Invalid {key} '{clean}'. Expected a positive integer.") from exc
    if parsed <= 0:
        raise ValueError(f"Invalid {key} '{clean}'. Expected a positive integer.")
    return parsed


def parse_non_negative_int(
    environ: Mapping[str, str],
    key: str,
    *,
    default: int,
) -> int:
    raw = environ.get(key)
    if raw is None or not raw.strip():
        return default
    clean = raw.strip()
    try:
        parsed = int(clean)
    except ValueError as exc:
        raise ValueError(f"Invalid {key} '{clean}'. Expected a non-negative integer.") from exc
    if parsed < 0:
        raise ValueError(f"Invalid {key} '{clean}'. Expected a non-negative integer.")
    return parsed


def parse_statement_cache_size(environ: Mapping[str, str], *, is_multi_tenant: bool) -> int | None:
    raw = environ.get(ENV_DB_STATEMENT_CACHE_SIZE)
    if raw is None or not raw.strip():
        return 0 if is_multi_tenant else None
    clean = raw.strip()
    try:
        parsed = int(clean)
    except ValueError as exc:
        raise ValueError(
            f"Invalid {ENV_DB_STATEMENT_CACHE_SIZE} '{clean}'. Expected a non-negative integer."
        ) from exc
    if parsed < 0:
        raise ValueError(
            f"Invalid {ENV_DB_STATEMENT_CACHE_SIZE} '{clean}'. Expected a non-negative integer."
        )
    return parsed
