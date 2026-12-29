"""Unit tests for Phase T3 Toxiproxy proxy catalog and toxic payload construction."""

from __future__ import annotations

from pathlib import Path

import pytest

from gridtwin.certification.toxiproxy_client import build_toxic_payload, load_proxy_specs

_REPO_ROOT = Path(__file__).resolve().parents[6]
_PROXIES_JSON = _REPO_ROOT / "apps" / "gridtwin" / "chaos" / "toxiproxy" / "proxies.json"


@pytest.mark.unit
def test_toxiproxy_proxy_specs_declare_pg_kafka_s3() -> None:
    specs = load_proxy_specs(_PROXIES_JSON)
    names = {s.name for s in specs}
    assert {"postgres_pg16", "redpanda_kafka", "rustfs_s3"}.issubset(names)
    for spec in specs:
        assert ":" in spec.listen
        assert ":" in spec.upstream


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
