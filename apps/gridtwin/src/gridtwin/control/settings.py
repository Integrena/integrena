"""Self-contained Shopify-style app configuration for GridTwin (GRIDTWIN_* namespace only).

GridTwin never reads Core's ``INTEGRENA_*`` infrastructure variables; external Kafka and
Object Store bridges are strictly opt-in via ``GRIDTWIN_*`` variables so the app boots
cleanly in standalone in-memory mode with zero external dependencies by default.
Secrets support Kubernetes External Secrets Operator mounted tmpfs files (``*_FILE``)
with atomic ``..data`` symlink resolution.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path

from gridtwin.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
)

_TRUE_VALUES: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES: frozenset[str] = frozenset({"0", "false", "no", "off"})


class GridTwinObjectStoreScheme(StrEnum):
    """Supported cloud-agnostic obstore object storage schemes for GridTwin."""

    S3 = "s3"
    AZBLOB = "azblob"
    GCS = "gcs"
    MEMORY = "memory"
    FILE = "file"


def _optional_str(env: Mapping[str, str], key: str) -> str | None:
    raw = env.get(key, "").strip()
    return raw if raw else None


def _read_secret(
    env: Mapping[str, str],
    *,
    value_key: str,
    file_key: str,
) -> str | None:
    """Resolve a secret from an ESO tmpfs file (*_FILE) first, falling back to inline env."""
    file_raw = _optional_str(env, file_key)
    if file_raw is not None:
        try:
            resolved = Path(file_raw).resolve(strict=True)
            if not resolved.is_file():
                raise ValueError(f"{file_key} must point to a regular file.")
            content = resolved.read_text(encoding="utf-8").strip()
        except (OSError, RuntimeError) as exc:
            raise ValueError(f"{file_key} could not be read: {exc}") from exc
        return content if content else None
    return _optional_str(env, value_key)


def _parse_bool(env: Mapping[str, str], key: str, *, default: bool) -> bool:
    raw = env.get(key, "").strip().lower()
    if not raw:
        return default
    if raw in _TRUE_VALUES:
        return True
    if raw in _FALSE_VALUES:
        return False
    raise ValueError(f"{key} must be a boolean ('true'/'false'/'1'/'0'), got {raw!r}.")


def _parse_scale(env: Mapping[str, str]) -> FleetScale:
    raw = env.get("GRIDTWIN_SCALE", "").strip()
    if not raw:
        return DEFAULT_LOCAL_SIMULATOR_SCALE
    try:
        return FleetScale(raw.upper())
    except ValueError as exc:
        valid = ", ".join(member.value for member in FleetScale)
        raise ValueError(f"GRIDTWIN_SCALE must be one of [{valid}], got {raw!r}.") from exc


def _parse_seed(env: Mapping[str, str]) -> int:
    raw = env.get("GRIDTWIN_SEED", "").strip()
    if not raw:
        return DEFAULT_LOCAL_SIMULATOR_SEED
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"GRIDTWIN_SEED must be an integer, got {raw!r}.") from exc


def _parse_object_store_scheme(env: Mapping[str, str]) -> GridTwinObjectStoreScheme:
    raw = env.get("GRIDTWIN_OBJECT_STORE_SCHEME", "").strip()
    if not raw:
        return GridTwinObjectStoreScheme.S3
    try:
        return GridTwinObjectStoreScheme(raw.lower())
    except ValueError as exc:
        valid = ", ".join(member.value for member in GridTwinObjectStoreScheme)
        raise ValueError(
            f"GRIDTWIN_OBJECT_STORE_SCHEME must be one of [{valid}], got {raw!r}."
        ) from exc


@dataclass(frozen=True, slots=True)
class GridTwinSettings:
    """Immutable runtime settings for the standalone GridTwin Virtual Utility app."""

    env: str = "local"
    scale: FleetScale = DEFAULT_LOCAL_SIMULATOR_SCALE
    seed: int = DEFAULT_LOCAL_SIMULATOR_SEED
    auto_tick: bool = False
    state_path: Path | None = None
    sftp_drop_dir: Path | None = None
    admin_token: str | None = field(default=None, repr=False)
    kafka_bootstrap_servers: str | None = None
    kafka_client_id: str = "integrena-gridtwin"
    object_store_endpoint: str | None = None
    object_store_scheme: GridTwinObjectStoreScheme = GridTwinObjectStoreScheme.S3
    object_store_bucket: str = "integrena-bronze"
    object_store_access_key: str = field(default="", repr=False)
    object_store_secret_key: str = field(default="", repr=False)
    object_store_region: str = "us-east-1"
    object_store_allow_http: bool = True

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> GridTwinSettings:
        """Load GridTwin settings strictly from ``GRIDTWIN_*`` environment variables."""
        source = env if env is not None else os.environ
        state_raw = _optional_str(source, "GRIDTWIN_STATE_PATH")
        sftp_raw = _optional_str(source, "GRIDTWIN_SFTP_DROP_DIR")
        return cls(
            env=_optional_str(source, "GRIDTWIN_ENV") or "local",
            scale=_parse_scale(source),
            seed=_parse_seed(source),
            auto_tick=_parse_bool(source, "GRIDTWIN_AUTO_TICK", default=False),
            state_path=Path(state_raw) if state_raw else None,
            sftp_drop_dir=Path(sftp_raw) if sftp_raw else None,
            admin_token=_read_secret(
                source,
                value_key="GRIDTWIN_ADMIN_TOKEN",
                file_key="GRIDTWIN_ADMIN_TOKEN_FILE",
            ),
            kafka_bootstrap_servers=_optional_str(source, "GRIDTWIN_KAFKA_BOOTSTRAP_SERVERS"),
            kafka_client_id=_optional_str(source, "GRIDTWIN_KAFKA_CLIENT_ID")
            or "integrena-gridtwin",
            object_store_endpoint=_optional_str(source, "GRIDTWIN_OBJECT_STORE_ENDPOINT"),
            object_store_scheme=_parse_object_store_scheme(source),
            object_store_bucket=_optional_str(source, "GRIDTWIN_OBJECT_STORE_BUCKET")
            or "integrena-bronze",
            object_store_access_key=_read_secret(
                source,
                value_key="GRIDTWIN_OBJECT_STORE_ACCESS_KEY",
                file_key="GRIDTWIN_OBJECT_STORE_ACCESS_KEY_FILE",
            )
            or "",
            object_store_secret_key=_read_secret(
                source,
                value_key="GRIDTWIN_OBJECT_STORE_SECRET_KEY",
                file_key="GRIDTWIN_OBJECT_STORE_SECRET_KEY_FILE",
            )
            or "",
            object_store_region=_optional_str(source, "GRIDTWIN_OBJECT_STORE_REGION")
            or "us-east-1",
            object_store_allow_http=_parse_bool(
                source, "GRIDTWIN_OBJECT_STORE_ALLOW_HTTP", default=True
            ),
        )


__all__ = ["GridTwinObjectStoreScheme", "GridTwinSettings"]
