"""Typed async Toxiproxy Admin API client with guaranteed fault cleanup."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx

from seedwork import JsonDict

DEFAULT_TOXIPROXY_URL = "http://127.0.0.1:8474"


@dataclass(frozen=True, slots=True)
class ProxySpec:
    """Declarative Toxiproxy TCP proxy definition."""

    name: str
    listen: str
    upstream: str
    enabled: bool = True


def load_proxy_specs(config_path: Path) -> tuple[ProxySpec, ...]:
    """Load declarative proxy definitions from apps/gridtwin/chaos/toxiproxy/proxies.json."""
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("proxies"), list):
        raise ValueError(f"Invalid Toxiproxy config at {config_path}: missing 'proxies' list.")
    specs: list[ProxySpec] = []
    for item in raw["proxies"]:
        if not isinstance(item, dict):
            continue
        specs.append(
            ProxySpec(
                name=str(item["name"]),
                listen=str(item["listen"]),
                upstream=str(item["upstream"]),
                enabled=bool(item.get("enabled", True)),
            )
        )
    return tuple(specs)


def build_toxic_payload(
    *,
    name: str,
    toxic_type: str,
    attributes: Mapping[str, int | float | str],
    stream: str = "downstream",
    toxicity: float = 1.0,
) -> JsonDict:
    """Build a valid Toxiproxy REST API toxic payload."""
    attrs: JsonDict = {k: v for k, v in attributes.items()}
    return {
        "name": name,
        "type": toxic_type,
        "stream": stream,
        "toxicity": toxicity,
        "attributes": attrs,
    }


class ToxiproxyClient:
    """Minimal typed async client for ghcr.io/shopify/toxiproxy Admin API."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        *,
        base_url: str = DEFAULT_TOXIPROXY_URL,
    ) -> None:
        self._http = http
        self._base_url = base_url.rstrip("/")

    async def is_reachable(self) -> bool:
        try:
            resp = await self._http.get(f"{self._base_url}/version", timeout=2.0)
            return resp.status_code == 200
        except httpx.HTTPError:
            return False

    async def ensure_proxy(self, spec: ProxySpec) -> None:
        existing = await self._http.get(f"{self._base_url}/proxies/{spec.name}", timeout=5.0)
        if existing.status_code == 200:
            await self.clear_toxics(spec.name)
            return
        resp = await self._http.post(
            f"{self._base_url}/proxies",
            json={
                "name": spec.name,
                "listen": spec.listen,
                "upstream": spec.upstream,
                "enabled": spec.enabled,
            },
            timeout=5.0,
        )
        resp.raise_for_status()

    async def clear_toxics(self, proxy_name: str) -> None:
        resp = await self._http.get(
            f"{self._base_url}/proxies/{proxy_name}/toxics",
            timeout=5.0,
        )
        if resp.status_code != 200:
            return
        toxics = resp.json()
        if not isinstance(toxics, list):
            return
        for item in toxics:
            if isinstance(item, dict) and isinstance(item.get("name"), str):
                await self._http.delete(
                    f"{self._base_url}/proxies/{proxy_name}/toxics/{item['name']}",
                    timeout=5.0,
                )

    async def reset_all(self) -> None:
        await self._http.post(f"{self._base_url}/reset", timeout=5.0)

    @asynccontextmanager
    async def with_toxic(
        self,
        *,
        proxy_name: str,
        toxic_name: str,
        toxic_type: str,
        attributes: Mapping[str, int | float | str],
        stream: str = "downstream",
        toxicity: float = 1.0,
    ) -> AsyncIterator[None]:
        """Inject a toxic on a proxy and unconditionally remove it on exit."""
        payload = build_toxic_payload(
            name=toxic_name,
            toxic_type=toxic_type,
            attributes=attributes,
            stream=stream,
            toxicity=toxicity,
        )
        resp = await self._http.post(
            f"{self._base_url}/proxies/{proxy_name}/toxics",
            json=payload,
            timeout=5.0,
        )
        resp.raise_for_status()
        try:
            yield
        finally:
            await self._http.delete(
                f"{self._base_url}/proxies/{proxy_name}/toxics/{toxic_name}",
                timeout=5.0,
            )
