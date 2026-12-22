"""Layer-1 contract tests for docker/docker-compose.local.yml parity."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from energy.manifest import ENERGY_STREAM_TRIGGERS
from pubsub.topics import dlq_topic_for

REPO_ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = REPO_ROOT / "docker" / "docker-compose.local.yml"


def _extract_indented_block(text: str, key: str, indent: int) -> str:
    prefix = " " * indent
    child_prefix = " " * (indent + 2)
    lines = text.splitlines()
    collecting = False
    collected: list[str] = []
    for line in lines:
        if not collecting:
            if line == f"{prefix}{key}:":
                collecting = True
            continue
        if line == "" or line.startswith(child_prefix):
            collected.append(line)
        else:
            break
    assert collecting, f"Block '{key}' (indent={indent}) not found in {COMPOSE_FILE}"
    return "\n".join(collected)


@pytest.mark.unit
def test_redpanda_init_provisions_every_energy_stream_topic() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    redpanda_init_block = _extract_indented_block(compose_text, "redpanda-init", indent=2)

    match = re.search(r"for topic in ([^;]+);", redpanda_init_block)
    assert match is not None, "redpanda-init must declare 'for topic in ...;' loop"
    declared_topics = set(match.group(1).split())

    expected_topics: set[str] = set()
    for trigger in ENERGY_STREAM_TRIGGERS:
        expected_topics.add(trigger.topic)
        expected_topics.add(dlq_topic_for(trigger.topic))

    assert expected_topics, "ENERGY_STREAM_TRIGGERS must declare at least one topic"
    missing = expected_topics - declared_topics
    assert not missing, f"docker-compose.local.yml redpanda-init missing topics: {sorted(missing)}"


@pytest.mark.unit
def test_distroless_openobserve_omits_shell_healthcheck() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    openobserve_block = _extract_indented_block(compose_text, "openobserve", indent=2)
    assert "healthcheck:" not in openobserve_block, (
        "openobserve is distroless (no /bin/sh); do not configure a shell healthcheck"
    )

    otel_block = _extract_indented_block(compose_text, "otel-collector", indent=2)
    depends_on_block = _extract_indented_block(otel_block, "depends_on", indent=4)
    openobserve_dep = _extract_indented_block(depends_on_block, "openobserve", indent=6)
    assert "condition: service_started" in openobserve_dep
