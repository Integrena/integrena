"""Typed, cloud-agnostic Integrena runtime settings loaded strictly from environment."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from config._parsers import (
    DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
    DEFAULT_DB_MAX_OVERFLOW,
    DEFAULT_DB_POOL_RECYCLE_SECONDS,
    DEFAULT_DB_POOL_SIZE,
    DEFAULT_DB_POOL_TIMEOUT_SECONDS,
    DEFAULT_ENABLED_MODULES,
    DEFAULT_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES,
    DEFAULT_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES,
    DEFAULT_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES,
    DEFAULT_VEE_MAX_DECODED_TABLE_BYTES,
    ENV_DATABASE_URL,
    ENV_DB_COMMAND_TIMEOUT_SECONDS,
    ENV_DB_MAX_OVERFLOW,
    ENV_DB_POOL_RECYCLE_SECONDS,
    ENV_DB_POOL_SIZE,
    ENV_DB_POOL_TIMEOUT_SECONDS,
    ENV_TENANCY_MODE,
    INSTANCE_ID_RE,
    parse_csv_tuple,
    parse_enabled_modules,
    parse_non_negative_int,
    parse_positive_int,
    parse_statement_cache_size,
    require_env,
)


class RuntimeEnvironment(StrEnum):
    """Supported deployment environments for an Integrena service instance."""

    LOCAL = "local"
    DEV = "dev"
    QA = "qa"
    UAT = "uat"
    PROD = "prod"


class TenancyMode(StrEnum):
    """Deployment isolation profile for core/services/{api,worker}."""

    DEDICATED = "dedicated"
    MULTI_TENANT = "multi_tenant"


class ObjectStoreScheme(StrEnum):
    """Supported cloud-agnostic object storage protocols (Rust obstore native dispatch)."""

    S3 = "s3"
    AZBLOB = "azblob"
    GCS = "gcs"


def _parse_tenancy_mode(environ: Mapping[str, str]) -> TenancyMode:
    raw = environ.get(ENV_TENANCY_MODE, TenancyMode.DEDICATED.value).strip().lower()
    resolved = raw or TenancyMode.DEDICATED.value
    try:
        return TenancyMode(resolved)
    except ValueError as exc:
        valid = ", ".join(member.value for member in TenancyMode)
        raise ValueError(
            f"Unsupported {ENV_TENANCY_MODE} '{resolved}'. Expected one of: {valid}."
        ) from exc


@dataclass(frozen=True)
class RuntimeSettings:
    """Explicit runtime configuration for a Dedicated Cell or Multi-Tenant host (fail-closed in non-local)."""

    env: RuntimeEnvironment
    instance_id: str
    database_url: str
    temporal_address: str
    temporal_namespace: str
    kafka_bootstrap_servers: str
    object_store_endpoint: str
    object_store_bucket: str
    iceberg_rest_uri: str
    clickhouse_enabled: bool
    clickhouse_url: str
    oidc_issuer_url: str
    oidc_jwks_uri: str
    secrets_dir: Path
    tenancy_mode: TenancyMode = TenancyMode.DEDICATED
    db_statement_cache_size: int | None = None
    db_pool_size: int = DEFAULT_DB_POOL_SIZE
    db_max_overflow: int = DEFAULT_DB_MAX_OVERFLOW
    db_pool_recycle_seconds: int = DEFAULT_DB_POOL_RECYCLE_SECONDS
    db_pool_timeout_seconds: int = DEFAULT_DB_POOL_TIMEOUT_SECONDS
    db_command_timeout_seconds: int = DEFAULT_DB_COMMAND_TIMEOUT_SECONDS
    control_plane_database_url: str = ""
    mt_app_slug: str = "platform"
    oidc_allowed_audiences: tuple[str, ...] = ("integrena-api",)
    trusted_proxy_cidrs: tuple[str, ...] = ()
    cell_org_unit_id: str = "opco_root"
    authz_manifest_path: Path | None = None
    connectors_manifest_path: Path | None = None
    mtls_dir: Path | None = None
    object_store_access_key: str = ""
    object_store_secret_key: str = ""
    object_store_allow_http: bool = False
    object_store_scheme: ObjectStoreScheme = ObjectStoreScheme.S3
    object_store_region: str = ""
    egress_allow_private_ips: bool = False
    egress_allowed_cidrs: tuple[str, ...] = ()
    egress_allowed_hosts: tuple[str, ...] = ()
    enabled_modules: tuple[str, ...] = DEFAULT_ENABLED_MODULES
    temporal_critical_max_concurrent_activities: int = (
        DEFAULT_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES
    )
    temporal_default_max_concurrent_activities: int = (
        DEFAULT_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES
    )
    temporal_batch_max_concurrent_activities: int = DEFAULT_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES
    vee_max_decoded_table_bytes: int = DEFAULT_VEE_MAX_DECODED_TABLE_BYTES

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> RuntimeSettings:
        env_map = os.environ if environ is None else environ
        raw_env = env_map.get("INTEGRENA_ENV", RuntimeEnvironment.LOCAL.value).strip().lower()
        resolved_env_name = raw_env or RuntimeEnvironment.LOCAL.value
        try:
            env = RuntimeEnvironment(resolved_env_name)
        except ValueError as exc:
            valid_envs = ", ".join(member.value for member in RuntimeEnvironment)
            raise ValueError(
                f"Unsupported INTEGRENA_ENV '{resolved_env_name}'. Expected one of: {valid_envs}."
            ) from exc
        is_local = env is RuntimeEnvironment.LOCAL
        tenancy_mode = _parse_tenancy_mode(env_map)
        clickhouse_enabled = (
            env_map.get("INTEGRENA_CLICKHOUSE_ENABLED", "false").strip().lower() == "true"
        )
        clickhouse_url = (
            require_env(
                env_map,
                "INTEGRENA_CLICKHOUSE_URL",
                local_default="http://localhost:8123",
                is_local=is_local,
            )
            if clickhouse_enabled
            else env_map.get("INTEGRENA_CLICKHOUSE_URL", "").strip()
        )
        raw_authz_manifest = env_map.get("INTEGRENA_AUTHZ_MANIFEST_PATH", "").strip()
        raw_connectors_manifest = env_map.get("INTEGRENA_CONNECTORS_MANIFEST_PATH", "").strip()
        raw_mtls_dir = env_map.get("INTEGRENA_MTLS_DIR", "").strip()
        cell_org_unit_id = (
            env_map.get("INTEGRENA_CELL_ORG_UNIT_ID", "opco_root").strip() or "opco_root"
        )
        raw_allow_http = env_map.get(
            "INTEGRENA_OBJECT_STORE_ALLOW_HTTP",
            "true" if is_local else "false",
        )
        raw_egress_private = env_map.get(
            "INTEGRENA_EGRESS_ALLOW_PRIVATE_IPS",
            "true" if is_local else "false",
        )
        raw_scheme = (
            env_map.get("INTEGRENA_OBJECT_STORE_SCHEME", ObjectStoreScheme.S3.value).strip().lower()
            or ObjectStoreScheme.S3.value
        )
        try:
            object_store_scheme = ObjectStoreScheme(raw_scheme)
        except ValueError as exc:
            valid_schemes = ", ".join(member.value for member in ObjectStoreScheme)
            raise ValueError(
                f"Unsupported INTEGRENA_OBJECT_STORE_SCHEME '{raw_scheme}'. "
                f"Expected one of: {valid_schemes}."
            ) from exc
        instance_id = require_env(
            env_map,
            "INTEGRENA_INSTANCE_ID",
            local_default="reference-sandbox",
            is_local=is_local,
        )
        if not INSTANCE_ID_RE.fullmatch(instance_id):
            raise ValueError(
                f"Invalid INTEGRENA_INSTANCE_ID '{instance_id}'. "
                "Expected 1-64 characters matching ^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$."
            )
        database_url = require_env(
            env_map,
            ENV_DATABASE_URL,
            local_default="postgresql+asyncpg://integrena:integrena_local@localhost:5432/integrena",
            is_local=is_local,
        )
        raw_cp_url = env_map.get("INTEGRENA_CONTROL_PLANE_DATABASE_URL", "").strip()
        if tenancy_mode is TenancyMode.MULTI_TENANT:
            control_plane_database_url = raw_cp_url or require_env(
                env_map,
                "INTEGRENA_CONTROL_PLANE_DATABASE_URL",
                local_default=database_url,
                is_local=is_local,
            )
        else:
            control_plane_database_url = raw_cp_url
        mt_app_slug = env_map.get("INTEGRENA_MT_APP_SLUG", "platform").strip() or "platform"
        temporal_address = require_env(
            env_map,
            "INTEGRENA_TEMPORAL_ADDRESS",
            local_default="localhost:7233",
            is_local=is_local,
        )
        kafka_bootstrap_servers = require_env(
            env_map,
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS",
            local_default="localhost:19092",
            is_local=is_local,
        )
        object_store_endpoint = require_env(
            env_map,
            "INTEGRENA_OBJECT_STORE_ENDPOINT",
            local_default="http://localhost:9000",
            is_local=is_local,
        )
        object_store_bucket = require_env(
            env_map,
            "INTEGRENA_OBJECT_STORE_BUCKET",
            local_default="integrena-data",
            is_local=is_local,
        )
        if "INTEGRENA_ICEBERG_REST_URI" in env_map:
            iceberg_rest_uri = env_map["INTEGRENA_ICEBERG_REST_URI"].strip()
        else:
            iceberg_rest_uri = "http://localhost:8181/api/catalog" if is_local else ""
        oidc_issuer_url = require_env(
            env_map,
            "INTEGRENA_OIDC_ISSUER_URL",
            local_default="http://localhost:8088/realms/integrena",
            is_local=is_local,
        )
        oidc_jwks_uri = require_env(
            env_map,
            "INTEGRENA_OIDC_JWKS_URI",
            local_default="http://localhost:8088/realms/integrena/protocol/openid-connect/certs",
            is_local=is_local,
        )
        raw_audiences = require_env(
            env_map,
            "INTEGRENA_OIDC_AUDIENCE",
            local_default="integrena-api",
            is_local=is_local,
        )
        oidc_allowed_audiences = parse_csv_tuple(raw_audiences)
        if not oidc_allowed_audiences:
            raise ValueError("INTEGRENA_OIDC_AUDIENCE must contain at least one non-empty value.")
        return cls(
            env=env,
            instance_id=instance_id,
            tenancy_mode=tenancy_mode,
            db_statement_cache_size=parse_statement_cache_size(
                env_map, is_multi_tenant=tenancy_mode is TenancyMode.MULTI_TENANT
            ),
            db_pool_size=parse_positive_int(
                env_map, ENV_DB_POOL_SIZE, default=DEFAULT_DB_POOL_SIZE
            ),
            db_max_overflow=parse_non_negative_int(
                env_map, ENV_DB_MAX_OVERFLOW, default=DEFAULT_DB_MAX_OVERFLOW
            ),
            db_pool_recycle_seconds=parse_positive_int(
                env_map,
                ENV_DB_POOL_RECYCLE_SECONDS,
                default=DEFAULT_DB_POOL_RECYCLE_SECONDS,
            ),
            db_pool_timeout_seconds=parse_positive_int(
                env_map,
                ENV_DB_POOL_TIMEOUT_SECONDS,
                default=DEFAULT_DB_POOL_TIMEOUT_SECONDS,
            ),
            db_command_timeout_seconds=parse_positive_int(
                env_map,
                ENV_DB_COMMAND_TIMEOUT_SECONDS,
                default=DEFAULT_DB_COMMAND_TIMEOUT_SECONDS,
            ),
            control_plane_database_url=control_plane_database_url,
            mt_app_slug=mt_app_slug,
            database_url=database_url,
            temporal_address=temporal_address,
            temporal_namespace=env_map.get("INTEGRENA_TEMPORAL_NAMESPACE", "default").strip()
            or "default",
            kafka_bootstrap_servers=kafka_bootstrap_servers,
            object_store_endpoint=object_store_endpoint,
            object_store_bucket=object_store_bucket,
            iceberg_rest_uri=iceberg_rest_uri,
            clickhouse_enabled=clickhouse_enabled,
            clickhouse_url=clickhouse_url,
            oidc_issuer_url=oidc_issuer_url,
            oidc_jwks_uri=oidc_jwks_uri,
            secrets_dir=Path(
                require_env(
                    env_map,
                    "INTEGRENA_SECRETS_DIR",
                    local_default="/tmp/secret-store",
                    is_local=is_local,
                )
            ),
            oidc_allowed_audiences=oidc_allowed_audiences,
            trusted_proxy_cidrs=parse_csv_tuple(env_map.get("INTEGRENA_TRUSTED_PROXY_CIDRS", "")),
            cell_org_unit_id=cell_org_unit_id,
            authz_manifest_path=Path(raw_authz_manifest) if raw_authz_manifest else None,
            connectors_manifest_path=(
                Path(raw_connectors_manifest) if raw_connectors_manifest else None
            ),
            mtls_dir=Path(raw_mtls_dir) if raw_mtls_dir else None,
            object_store_access_key=env_map.get(
                "INTEGRENA_OBJECT_STORE_ACCESS_KEY",
                "rustfsadmin" if is_local else "",
            ).strip(),
            object_store_secret_key=env_map.get(
                "INTEGRENA_OBJECT_STORE_SECRET_KEY",
                "rustfsadmin" if is_local else "",
            ).strip(),
            object_store_allow_http=raw_allow_http.strip().lower() == "true",
            object_store_scheme=object_store_scheme,
            object_store_region=(
                env_map.get("INTEGRENA_OBJECT_STORE_REGION", "").strip()
                or env_map.get("AWS_REGION", "").strip()
            ),
            egress_allow_private_ips=raw_egress_private.strip().lower() == "true",
            egress_allowed_cidrs=parse_csv_tuple(env_map.get("INTEGRENA_EGRESS_ALLOWED_CIDRS", "")),
            egress_allowed_hosts=parse_csv_tuple(env_map.get("INTEGRENA_EGRESS_ALLOWED_HOSTS", "")),
            enabled_modules=parse_enabled_modules(env_map),
            temporal_critical_max_concurrent_activities=parse_positive_int(
                env_map,
                "INTEGRENA_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES",
                default=DEFAULT_TEMPORAL_CRITICAL_MAX_CONCURRENT_ACTIVITIES,
            ),
            temporal_default_max_concurrent_activities=parse_positive_int(
                env_map,
                "INTEGRENA_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES",
                default=DEFAULT_TEMPORAL_DEFAULT_MAX_CONCURRENT_ACTIVITIES,
            ),
            temporal_batch_max_concurrent_activities=parse_positive_int(
                env_map,
                "INTEGRENA_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES",
                default=DEFAULT_TEMPORAL_BATCH_MAX_CONCURRENT_ACTIVITIES,
            ),
            vee_max_decoded_table_bytes=parse_positive_int(
                env_map,
                "INTEGRENA_VEE_MAX_DECODED_TABLE_BYTES",
                default=DEFAULT_VEE_MAX_DECODED_TABLE_BYTES,
            ),
        )
