"""Layer-1 unit tests for local_dev TCP probe loopback resolution."""

from __future__ import annotations

import pytest

from scripts.local_dev import LocalServiceProbe, ProbeKind, evaluate_probe


@pytest.mark.unit
def test_evaluate_probe_tcp_succeeds_on_ipv4_without_ipv6_fallback() -> None:
    attempts: list[tuple[str, int, float]] = []

    def _connector(host: str, port: int, timeout: float) -> bool:
        attempts.append((host, port, timeout))
        return host == "127.0.0.1"

    probe = LocalServiceProbe(
        name="IPv4 Test Service",
        kind=ProbeKind.TCP,
        host="127.0.0.1",
        port=5173,
    )
    assert evaluate_probe(probe, timeout_seconds=1.0, tcp_connect=_connector) is True
    assert attempts == [("127.0.0.1", 5173, 0.5)]


@pytest.mark.unit
def test_evaluate_probe_tcp_falls_back_to_ipv6_loopback() -> None:
    attempts: list[tuple[str, int, float]] = []

    def _connector(host: str, port: int, timeout: float) -> bool:
        attempts.append((host, port, timeout))
        return host == "::1"

    probe = LocalServiceProbe(
        name="IPv6 Only Vite Service",
        kind=ProbeKind.TCP,
        host="127.0.0.1",
        port=5173,
    )
    assert evaluate_probe(probe, timeout_seconds=1.0, tcp_connect=_connector) is True
    assert attempts == [("127.0.0.1", 5173, 0.5), ("::1", 5173, 0.5)]


@pytest.mark.unit
def test_evaluate_probe_tcp_does_not_add_ipv6_for_non_loopback_host() -> None:
    attempts: list[tuple[str, int, float]] = []

    def _connector(host: str, port: int, timeout: float) -> bool:
        attempts.append((host, port, timeout))
        return False

    probe = LocalServiceProbe(
        name="Remote Service",
        kind=ProbeKind.TCP,
        host="10.0.0.5",
        port=5432,
    )
    assert evaluate_probe(probe, timeout_seconds=1.0, tcp_connect=_connector) is False
    assert attempts == [("10.0.0.5", 5432, 1.0)]
