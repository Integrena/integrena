"""Layer-3 API contract tests for capability profiles, curated discovery, and topic/path inspection."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from api.adapters import ObjectStoragePathInspector
from api.main import create_app
from api.ports import ApiRuntime
from audit import OperatorAuditEntry, PlatformAuditAction
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionSpec,
    DiscoveredEntitiesResult,
    DiscoveredEntityField,
    DiscoveredEntitySchema,
    DiscoverySource,
    DiscoveryStrategy,
    EntityBatchPage,
    InspectedMessageSampleDto,
    InspectedTopicDto,
    TopicInspectionResult,
)
from seedwork import DomainError, Result, TransientError
from storage.adapters import ObstoreObjectStorage

from ._connection_test_fakes import InMemoryConnectionRepo
from ._fakes import InMemoryPlatformOpsStore, OidcTestHarness

_NOW = datetime(2026, 12, 29, 12, 0, 0, tzinfo=UTC)


class _SpyDiscoveryConnector:
    def __init__(self) -> None:
        self.calls: list[tuple[str, DiscoveryStrategy | None]] = []

    async def test_connection(
        self, endpoint_url: str, *, headers: object = None
    ) -> Result[str, DomainError]:
        _ = (endpoint_url, headers)
        return Result.ok("HTTP 200 OK")

    async def discover_entities(
        self,
        endpoint_url: str,
        *,
        vendor: str,
        headers: object = None,
        strategy: DiscoveryStrategy | None = None,
    ) -> Result[DiscoveredEntitiesResult, DomainError]:
        _ = (endpoint_url, headers)
        self.calls.append((vendor, strategy))
        source = (
            DiscoverySource.CURATED_CATALOG
            if strategy is DiscoveryStrategy.CURATED_CATALOG
            else DiscoverySource.LIVE_METADATA
        )
        return Result.ok(
            DiscoveredEntitiesResult(
                source=source,
                entities=(
                    DiscoveredEntitySchema(
                        name="IntervalReadings",
                        canonical_entity_type="INTERVAL_READING",
                        primary_key="reading_id",
                        fields=(DiscoveredEntityField("reading_id", "string", False),),
                    ),
                ),
            )
        )

    async def fetch_entity_batch(
        self,
        endpoint_url: str,
        *,
        entity_name: str,
        cursor: str | None = None,
        headers: object = None,
    ) -> Result[EntityBatchPage, DomainError]:
        _ = (endpoint_url, cursor, headers)
        return Result.ok(EntityBatchPage(entity_name=entity_name, records=()))


class _FakeTopicInspector:
    def __init__(self) -> None:
        self.peek_calls = 0

    async def inspect_topics(
        self,
        connection: ConnectionSpec,
        *,
        peek_topic: str | None = None,
        peek_limit: int = 0,
    ) -> Result[TopicInspectionResult, DomainError]:
        _ = connection
        topics = (InspectedTopicDto(topic="energy.outages.realtime", partition_count=3),)
        if peek_limit > 0 and peek_topic is not None:
            self.peek_calls += 1
            return Result.ok(
                TopicInspectionResult(
                    topics=topics,
                    samples=(
                        InspectedMessageSampleDto(
                            topic=peek_topic,
                            partition=0,
                            offset=42,
                            timestamp_utc=_NOW,
                            key="mtr-1",
                            payload_preview='{"meter":"MTR-1"}',
                            truncated=False,
                        ),
                    ),
                )
            )
        return Result.ok(TopicInspectionResult(topics=topics))


class _FailingAuditOpsStore(InMemoryPlatformOpsStore):
    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        _ = entry
        return Result.fail(
            TransientError(
                code="AUDIT_STORE_DOWN",
                message="Audit log store unavailable",
                remediation_hint="Retry when PostgreSQL recovers.",
            )
        )


@pytest.mark.unit
def test_catalog_detail_capabilities_omit_legacy_booleans() -> None:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    mdm_conn = ConnectionSpec.create(
        slug="oracle-mdm",
        name="Oracle MDM",
        category="MDM",
        vendor="oracle_mdm",
        protocol=ConnectionProtocol.REST,
        endpoint_url="https://mdm.utility.internal/api",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    conn_repo.connections[mdm_conn.id] = mdm_conn
    spy = _SpyDiscoveryConnector()

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=conn_repo,
            discovery_connector=spy,
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    cat_resp = client.get("/api/v1/connections/catalog", headers=op_headers)
    assert cat_resp.status_code == 200
    first_item = cat_resp.json()["items"][0]
    assert "capabilities" in first_item
    assert "supports_discovery" not in first_item
    assert "supports_webhooks" not in first_item

    detail_resp = client.get(f"/api/v1/connections/{mdm_conn.id}", headers=op_headers)
    assert detail_resp.status_code == 200
    caps = detail_resp.json()["capabilities"]
    assert caps["discovery_strategy"] == DiscoveryStrategy.CURATED_CATALOG.value
    assert caps["inspection_tabs"] == ["ENTITIES", "WEBHOOKS"]

    disc_resp = client.post(f"/api/v1/connections/{mdm_conn.id}/discover", headers=op_headers)
    assert disc_resp.status_code == 200
    assert disc_resp.json()["discovery_source"] == DiscoverySource.CURATED_CATALOG.value
    assert spy.calls == [("oracle_mdm", DiscoveryStrategy.CURATED_CATALOG)]


@pytest.mark.unit
def test_topic_inspection_enforces_audit_first_rbac_guard() -> None:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    kafka_conn = ConnectionSpec.create(
        slug="redpanda-bus",
        name="Redpanda Bus",
        category="MESSAGING",
        vendor="kafka",
        protocol=ConnectionProtocol.KAFKA,
        endpoint_url="localhost:19092",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    conn_repo.connections[kafka_conn.id] = kafka_conn

    inspector = _FakeTopicInspector()
    ops_store = InMemoryPlatformOpsStore()
    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=ops_store,
            connection_repo=conn_repo,
            topic_inspector=inspector,
        )
    )
    client = TestClient(app)
    viewer_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_viewer')}"}
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    assert (
        client.post(
            f"/api/v1/connections/{kafka_conn.id}/inspect/topics", headers=viewer_headers
        ).status_code
        == 403
    )

    ok_resp = client.post(
        f"/api/v1/connections/{kafka_conn.id}/inspect/topics",
        headers=op_headers,
        json={"peek_topic": "energy.outages.realtime", "peek_limit": 2},
    )
    assert ok_resp.status_code == 200
    assert ok_resp.json()["topics"][0]["topic"] == "energy.outages.realtime"
    assert len(ok_resp.json()["samples"]) == 1
    assert any(
        a.action == PlatformAuditAction.TOPIC_SAMPLE_INSPECTED.value
        for a in ops_store.audit_entries
    )

    failing_inspector = _FakeTopicInspector()
    fail_app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=_FailingAuditOpsStore(),
            connection_repo=conn_repo,
            topic_inspector=failing_inspector,
        )
    )
    fail_resp = TestClient(fail_app).post(
        f"/api/v1/connections/{kafka_conn.id}/inspect/topics",
        headers=op_headers,
        json={"peek_topic": "energy.outages.realtime", "peek_limit": 1},
    )
    assert fail_resp.status_code == 503
    assert failing_inspector.peek_calls == 0


@pytest.mark.unit
async def test_path_inspection_evaluates_glob_with_traversal_block() -> None:
    oidc = OidcTestHarness()
    conn_repo = InMemoryConnectionRepo()
    sftp_conn = ConnectionSpec.create(
        slug="sftp-ami",
        name="SFTP AMI Drop",
        category="SFTP",
        vendor="sftp",
        protocol=ConnectionProtocol.SFTP,
        endpoint_url="sftp://127.0.0.1:2222/drops",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_NOW,
    ).unwrap()
    conn_repo.connections[sftp_conn.id] = sftp_conn

    mem_store = ObstoreObjectStorage.in_memory()
    assert (await mem_store.put_bytes("drops/ami/readings_01.xml", b"<xml/>")).is_ok
    assert (await mem_store.put_bytes("drops/ami/notes.txt", b"hello")).is_ok

    app = create_app(
        runtime=ApiRuntime(
            authz_runtime=oidc.authz_runtime,
            platform_ops_store=InMemoryPlatformOpsStore(),
            connection_repo=conn_repo,
            path_inspector=ObjectStoragePathInspector(object_storage=mem_store),
        )
    )
    client = TestClient(app)
    op_headers = {"Authorization": f"Bearer {oidc.mint_token('usr_operator')}"}

    ok_resp = client.post(
        f"/api/v1/connections/{sftp_conn.id}/inspect/paths",
        headers=op_headers,
        json={"directory": "ami", "glob_pattern": "*.xml"},
    )
    assert ok_resp.status_code == 200
    body = ok_resp.json()
    assert body["matched_count"] == 1
    assert any(
        e["name"] == "readings_01.xml"
        and e["matches_glob"]
        and e["size_bytes"] == len(b"<xml/>")
        and e["modified_at_utc"] is not None
        for e in body["entries"]
    )

    bad_resp = client.post(
        f"/api/v1/connections/{sftp_conn.id}/inspect/paths",
        headers=op_headers,
        json={"directory": "../etc/passwd", "glob_pattern": "*"},
    )
    assert bad_resp.status_code == 422
    assert bad_resp.json()["detail"]["code"] == "PATH_TRAVERSAL_BLOCKED"
