"""Layer-1 contract tests for docker/docker-compose.local.yml parity."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from energy.manifest import ENERGY_STREAM_TRIGGERS
from pubsub.topics import DATA_WEBHOOK_INGRESS_TOPIC, dlq_topic_for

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

    expected_topics: set[str] = {
        DATA_WEBHOOK_INGRESS_TOPIC,
        dlq_topic_for(DATA_WEBHOOK_INGRESS_TOPIC),
    }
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


@pytest.mark.unit
def test_local_compose_configures_postgres_dbm_clickhouse_metrics() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    postgres_block = _extract_indented_block(compose_text, "postgres", indent=2)
    assert "shared_preload_libraries=pg_stat_statements" in postgres_block
    assert "postgres-init-observability.sql" in postgres_block

    clickhouse_block = _extract_indented_block(compose_text, "clickhouse", indent=2)
    assert "clickhouse-prometheus.xml" in clickhouse_block

    otel_config = (REPO_ROOT / "docker" / "config" / "otel-collector-config.yml").read_text(
        encoding="utf-8"
    )
    assert "_o2_dbm_server" in otel_config
    assert "hostmetrics:" in otel_config
    assert "kafkametrics:" in otel_config
    assert "clickhouse:9363" in otel_config


@pytest.mark.unit
def test_polaris_local_realm_matches_bootstrap_credentials() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    polaris_block = _extract_indented_block(compose_text, "polaris", indent=2)
    assert "POLARIS_BOOTSTRAP_CREDENTIALS: default-realm,root,s3cr3t" in polaris_block
    assert "POLARIS_REALM_CONTEXT_REALMS: default-realm" in polaris_block
    assert 'POLARIS_REALM_CONTEXT_REQUIRE_HEADER: "false"' in polaris_block


@pytest.mark.unit
def test_testing_profile_pins_toxiproxy_k6_images() -> None:
    compose_text = COMPOSE_FILE.read_text(encoding="utf-8")
    toxi_block = _extract_indented_block(compose_text, "toxiproxy", indent=2)
    k6_block = _extract_indented_block(compose_text, "k6", indent=2)
    assert 'profiles: ["testing"]' in toxi_block
    assert "ghcr.io/shopify/toxiproxy:2.11.0" in toxi_block
    assert ":latest" not in toxi_block
    assert 'profiles: ["testing"]' in k6_block
    assert "grafana/k6:0.57.0" in k6_block
    assert ":latest" not in k6_block
