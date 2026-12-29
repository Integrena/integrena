"""Typed live-cell HTTP, OIDC, HMAC, PostgreSQL, and Kafka harness for GridTwin Certification."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import TracebackType

import httpx
from sqlalchemy import text

from database import DatabaseProvider
from pubsub import (
    DATA_WEBHOOK_INGRESS_TOPIC,
    KafkaMessagePublisher,
    KafkaProducerConfig,
    PubSubEnvelope,
)
from security import HmacSha256Signer

SAP_CONNECTION_SLUG = "gridtwin-sap-isu"
SAP_WEBHOOK_SLUG = "gridtwin-sap-isu-realtime"
SAP_WEBHOOK_SECRET_REF = "sap_isu_webhook_hmac"
OUTAGE_STREAM_TOPIC = "energy.outages.realtime"
WEBHOOK_INGRESS_TOPIC = DATA_WEBHOOK_INGRESS_TOPIC


class OperatorRole(StrEnum):
    """Seeded Keycloak OIDC RBAC personas for live certification."""

    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


_ROLE_CREDENTIALS: Mapping[OperatorRole, tuple[str, str]] = {
    OperatorRole.ADMIN: ("admin@utility.local", "integrena123"),
    OperatorRole.OPERATOR: ("operator@utility.local", "integrena123"),
    OperatorRole.VIEWER: ("viewer@utility.local", "integrena123"),
}


def role_credentials(role: OperatorRole) -> tuple[str, str]:
    """Return the seeded (username, password) pair for a Keycloak RBAC persona."""
    return _ROLE_CREDENTIALS[role]


@dataclass(frozen=True, slots=True)
class CertificationConfig:
    """Connection endpoints for running live certification against a local or staging Utility Cell."""

    api_base_url: str = "http://127.0.0.1:8000"
    gridtwin_base_url: str = "http://127.0.0.1:9100"
    keycloak_token_url: str = "http://localhost:8088/realms/integrena/protocol/openid-connect/token"
    keycloak_client_id: str = "integrena-web-cockpit"
    database_url: str = "postgresql+asyncpg://integrena:integrena_local@127.0.0.1:5432/integrena"
    kafka_bootstrap_servers: str = "127.0.0.1:19092"
    temporal_address: str = "127.0.0.1:7233"
    temporal_namespace: str = "default"
    utility_timezone: str = "Asia/Kolkata"
    gridtwin_admin_token: str = ""
    secrets_dirs: tuple[Path, ...] = (
        Path("/tmp/integrena-secrets"),
        Path(".local/secrets"),
    )

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> CertificationConfig:
        env = os.environ if environ is None else environ
        return cls(
            api_base_url=env.get("INTEGRENA_CERT_API_URL", "http://127.0.0.1:8000").rstrip("/"),
            gridtwin_base_url=env.get(
                "INTEGRENA_CERT_GRIDTWIN_URL", "http://127.0.0.1:9100"
            ).rstrip("/"),
            keycloak_token_url=env.get(
                "INTEGRENA_CERT_KEYCLOAK_TOKEN_URL",
                "http://localhost:8088/realms/integrena/protocol/openid-connect/token",
            ),
            keycloak_client_id=env.get(
                "INTEGRENA_CERT_KEYCLOAK_CLIENT_ID", "integrena-web-cockpit"
            ),
            database_url=env.get(
                "INTEGRENA_DATABASE_URL",
                "postgresql+asyncpg://integrena:integrena_local@127.0.0.1:5432/integrena",
            ),
            kafka_bootstrap_servers=env.get("INTEGRENA_KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092"),
            temporal_address=env.get("INTEGRENA_TEMPORAL_ADDRESS", "127.0.0.1:7233"),
            temporal_namespace=env.get("INTEGRENA_TEMPORAL_NAMESPACE", "default"),
            utility_timezone=env.get("INTEGRENA_CELL_TIMEZONE", "Asia/Kolkata"),
            gridtwin_admin_token=env.get("GRIDTWIN_ADMIN_TOKEN", ""),
        )


class LiveCellClient:
    """Async resource holder providing OIDC tokens, signed webhooks, SQL queries, and Kafka publish."""

    def __init__(
        self,
        config: CertificationConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.config = config
        self._http: httpx.AsyncClient | None = http_client
        self._owns_http: bool = http_client is None
        self._db: DatabaseProvider | None = None
        self._kafka: KafkaMessagePublisher | None = None
        self._tokens: dict[OperatorRole, str] = {}
        self._signer = HmacSha256Signer()

    async def __aenter__(self) -> LiveCellClient:
        if self._http is None:
            self._http = httpx.AsyncClient(
                timeout=20.0,
                limits=httpx.Limits(max_connections=64, max_keepalive_connections=32),
            )
            self._owns_http = True
        self._db = DatabaseProvider.from_url(self.config.database_url, pool_size=4, max_overflow=4)
        self._kafka = KafkaMessagePublisher(
            KafkaProducerConfig(
                bootstrap_servers=self.config.kafka_bootstrap_servers,
                client_id="gridtwin-certification",
                linger_ms=5,
                request_timeout_ms=10_000,
                delivery_timeout_ms=15_000,
            )
        )
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        _ = (exc_type, exc, tb)
        if self._kafka is not None:
            await self._kafka.close()
        if self._db is not None:
            await self._db.close()
        if self._http is not None and self._owns_http:
            await self._http.aclose()

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None:
            raise RuntimeError("LiveCellClient must be entered as an async context manager.")
        return self._http

    async def token_for(self, role: OperatorRole) -> str:
        cached = self._tokens.get(role)
        if cached is not None:
            return cached
        username, password = _ROLE_CREDENTIALS[role]
        resp = await self.http.post(
            self.config.keycloak_token_url,
            data={
                "grant_type": "password",
                "client_id": self.config.keycloak_client_id,
                "username": username,
                "password": password,
            },
        )
        resp.raise_for_status()
        payload = resp.json()
        token = str(payload["access_token"])
        self._tokens[role] = token
        return token

    async def auth_headers(self, role: OperatorRole = OperatorRole.ADMIN) -> dict[str, str]:
        return {"Authorization": f"Bearer {await self.token_for(role)}"}

    def read_secret(self, secret_ref: str) -> str:
        for base_dir in self.config.secrets_dirs:
            candidate = base_dir / secret_ref
            if candidate.is_file():
                return candidate.read_text(encoding="utf-8").strip()
        raise FileNotFoundError(f"Secret '{secret_ref}' not found in {self.config.secrets_dirs}")

    def sign_hmac(self, *, secret: str, timestamp_unix: int, body: bytes) -> str:
        return self._signer.sign(
            secret=secret.encode("utf-8"),
            payload=body,
            timestamp_unix=timestamp_unix,
        ).unwrap()

    async def fetch_scalar_int(self, sql: str, params: Mapping[str, object] | None = None) -> int:
        if self._db is None:
            raise RuntimeError("LiveCellClient DB provider is not initialized.")
        async with self._db.session() as session:
            val = (await session.execute(text(sql), params or {})).scalar_one_or_none()
            return int(val) if val is not None else 0

    async def fetch_first_row(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> dict[str, object] | None:
        if self._db is None:
            raise RuntimeError("LiveCellClient DB provider is not initialized.")
        async with self._db.session() as session:
            row = (await session.execute(text(sql), params or {})).mappings().first()
            return dict(row) if row is not None else None

    async def fetch_strings(
        self, sql: str, params: Mapping[str, object] | None = None
    ) -> tuple[str, ...]:
        if self._db is None:
            raise RuntimeError("LiveCellClient DB provider is not initialized.")
        async with self._db.session() as session:
            rows = (await session.execute(text(sql), params or {})).scalars().all()
            return tuple(str(v) for v in rows)

    async def execute_sql(self, sql: str, params: Mapping[str, object] | None = None) -> None:
        if self._db is None:
            raise RuntimeError("LiveCellClient DB provider is not initialized.")
        async with self._db.session() as session:
            await session.execute(text(sql), params or {})
            await session.commit()

    async def publish_kafka(
        self,
        *,
        topic: str,
        partition_key: str,
        payload_bytes: bytes,
        event_type: str,
    ) -> None:
        if self._kafka is None:
            raise RuntimeError("LiveCellClient Kafka publisher is not initialized.")
        env = PubSubEnvelope.create(
            event_type=event_type,
            payload_bytes=payload_bytes,
            partition_key=partition_key,
        ).unwrap()
        res = await self._kafka.publish(f"kafka://{topic}", env)
        if res.is_err:
            raise RuntimeError(f"Kafka publish to '{topic}' failed: {res.unwrap_err().message}")
