"""Unit tests for Toxiproxy proxy catalog, payload builder, and async REST client."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI, HTTPException

from gridtwin.certification.toxiproxy_client import (
    ProxySpec,
    ToxiproxyClient,
    build_toxic_payload,
    load_proxy_specs,
)

_REPO_ROOT = Path(__file__).resolve().parents[6]
_PROXIES_JSON = _REPO_ROOT / "apps" / "gridtwin" / "chaos" / "toxiproxy" / "proxies.json"


def _build_fake_toxiproxy_app() -> tuple[FastAPI, dict[str, dict[str, object]], list[str]]:
    app = FastAPI()
    proxies: dict[str, dict[str, object]] = {}
    toxics_by_proxy: dict[str, list[dict[str, object]]] = {}
    events: list[str] = []

    @app.get("/version")
    async def version() -> dict[str, str]:
        return {"version": "2.11.0"}

    @app.get("/proxies/{name}")
    async def get_proxy(name: str) -> dict[str, object]:
        if name not in proxies:
            raise HTTPException(status_code=404, detail="not found")
        return proxies[name]

    @app.post("/proxies")
    async def create_proxy(body: dict[str, object]) -> dict[str, object]:
        name = str(body["name"])
        proxies[name] = body
        toxics_by_proxy.setdefault(name, [])
        events.append(f"create:{name}")
        return body

    @app.get("/proxies/{name}/toxics")
    async def list_toxics(name: str) -> list[dict[str, object]]:
        if name not in proxies:
            raise HTTPException(status_code=404, detail="not found")
        return list(toxics_by_proxy.get(name, []))

    @app.post("/proxies/{name}/toxics")
    async def add_toxic(name: str, body: dict[str, object]) -> dict[str, object]:
        toxics_by_proxy.setdefault(name, []).append(body)
        events.append(f"add_toxic:{name}:{body['name']}")
        return body

    @app.delete("/proxies/{name}/toxics/{toxic_name}")
    async def del_toxic(name: str, toxic_name: str) -> dict[str, str]:
        toxics_by_proxy[name] = [
            t for t in toxics_by_proxy.get(name, []) if t.get("name") != toxic_name
        ]
        events.append(f"del_toxic:{name}:{toxic_name}")
        return {"deleted": toxic_name}

    @app.post("/reset")
    async def reset() -> dict[str, str]:
        for name in toxics_by_proxy:
            toxics_by_proxy[name] = []
        events.append("reset")
        return {"status": "ok"}

    return app, proxies, events


@pytest.mark.unit
def test_toxiproxy_proxy_specs_declare_pg_kafka_s3() -> None:
    specs = load_proxy_specs(_PROXIES_JSON)
    names = {s.name for s in specs}
    assert {"postgres_pg16", "redpanda_kafka", "rustfs_s3"}.issubset(names)
    for spec in specs:
        assert ":" in spec.listen
        assert ":" in spec.upstream


@pytest.mark.unit
def test_load_proxy_specs_rejects_malformed_json(tmp_path: Path) -> None:
    bad = tmp_path / "bad.json"
    bad.write_text('{"invalid": true}', encoding="utf-8")
    with pytest.raises(ValueError, match="missing 'proxies'"):
        load_proxy_specs(bad)


@pytest.mark.unit
def test_build_toxic_payload_preserves_attributes() -> None:
    payload = build_toxic_payload(
        name="pg_lat",
        toxic_type="latency",
        attributes={"latency": 350, "jitter": 25},
    )
    assert payload["name"] == "pg_lat"
    assert payload["type"] == "latency"
    assert payload["stream"] == "downstream"
    assert payload["attributes"] == {"latency": 350, "jitter": 25}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_toxiproxy_client_lifecycle_guarantees_toxic_cleanup() -> None:
    app, proxies, events = _build_fake_toxiproxy_app()
    transport = httpx.ASGITransport(app=app)
    spec = ProxySpec(name="postgres_pg16", listen="0.0.0.0:15432", upstream="postgres:5432")
    async with httpx.AsyncClient(transport=transport, base_url="http://toxi.test") as http:
        client = ToxiproxyClient(http, base_url="http://toxi.test")
        assert await client.is_reachable() is True
        await client.ensure_proxy(spec)
        assert "postgres_pg16" in proxies

        async with client.with_toxic(
            proxy_name="postgres_pg16",
            toxic_name="lat_1",
            toxic_type="latency",
            attributes={"latency": 200},
        ):
            assert "add_toxic:postgres_pg16:lat_1" in events
        assert "del_toxic:postgres_pg16:lat_1" in events

        with pytest.raises(RuntimeError, match="boom"):
            async with client.with_toxic(
                proxy_name="postgres_pg16",
                toxic_name="reset_1",
                toxic_type="reset_peer",
                attributes={"timeout": 0},
            ):
                raise RuntimeError("boom")
        assert "del_toxic:postgres_pg16:reset_1" in events

        await client.ensure_proxy(spec)
        await client.clear_toxics("missing_proxy")
        await client.reset_all()
        assert "reset" in events
