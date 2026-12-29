"""Unit tests for CertificationConfig and LiveCellClient OIDC, HMAC, and secret helpers."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

from gridtwin.certification.client import (
    CertificationConfig,
    LiveCellClient,
    OperatorRole,
    role_credentials,
)


@pytest.mark.unit
def test_certification_config_from_env_resolves_overrides() -> None:
    cfg = CertificationConfig.from_env(
        {
            "INTEGRENA_CERT_API_URL": "http://api.local:8000/",
            "INTEGRENA_CELL_TIMEZONE": "America/New_York",
        }
    )
    assert cfg.api_base_url == "http://api.local:8000"
    assert cfg.utility_timezone == "America/New_York"
    assert role_credentials(OperatorRole.ADMIN)[0] == "admin@utility.local"


@pytest.mark.unit
def test_live_cell_client_reads_secrets_signs_hmac(tmp_path: Path) -> None:
    secret_file = tmp_path / "sap_hmac"
    secret_file.write_text("super-secret-value\n", encoding="utf-8")
    client = LiveCellClient(CertificationConfig(secrets_dirs=(tmp_path,)))
    assert client.read_secret("sap_hmac") == "super-secret-value"
    with pytest.raises(FileNotFoundError):
        client.read_secret("missing_secret")
    sig = client.sign_hmac(secret="super-secret-value", timestamp_unix=1700000000, body=b"{}")
    assert len(sig) == 64
    assert all(ch in "0123456789abcdef" for ch in sig)
    with pytest.raises(RuntimeError, match="context manager"):
        _ = client.http


@pytest.mark.unit
@pytest.mark.asyncio
async def test_live_cell_client_guards_uninitialized_resources() -> None:
    client = LiveCellClient(CertificationConfig())
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_scalar_int("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_first_row("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.fetch_strings("SELECT 1")
    with pytest.raises(RuntimeError, match="DB provider"):
        await client.execute_sql("SELECT 1")
    with pytest.raises(RuntimeError, match="Kafka publisher"):
        await client.publish_kafka(
            topic="t", partition_key="k", payload_bytes=b"{}", event_type="e"
        )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_live_cell_client_caches_oidc_tokens_per_role() -> None:
    calls = 0
    app = FastAPI()

    @app.post("/token")
    async def token_endpoint() -> dict[str, str]:
        nonlocal calls
        calls += 1
        return {"access_token": f"jwt-token-{calls}"}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://idp.test") as http:
        client = LiveCellClient(
            CertificationConfig(keycloak_token_url="http://idp.test/token"),
            http_client=http,
        )
        hdr1 = await client.auth_headers(OperatorRole.ADMIN)
        hdr2 = await client.auth_headers(OperatorRole.ADMIN)
        assert hdr1 == {"Authorization": "Bearer jwt-token-1"}
        assert hdr2 == hdr1
        assert calls == 1
