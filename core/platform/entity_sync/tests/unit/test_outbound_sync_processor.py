"""Pure unit tests for platform EntityOutboundSyncProcessor, parent resolution, and stream handlers."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAuditRepositoryPort
from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    PlatformConnectionCategory,
)
from entity_map.domain import (
    EntitySyncRoute,
    GemOperation,
    GemSyncStatus,
    GlobalEntityMapEntry,
    SyncDirection,
)
from entity_map.testing import InMemoryEntitySyncRouteRepository, InMemoryGlobalEntityMapRepository
from entity_sync import (
    EntityInboundSyncProcessor,
    EntityOutboundSyncProcessor,
    EntitySyncErrorCode,
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    build_syncable_entity_registry,
)
from pubsub import ConsumerVerdict, ReceivedMessage
from seedwork import AuthenticationError, DomainError, Result

from ._fakes import (
    InMemoryConnectionRepo,
    InMemoryDeliveryExecutor,
    InMemoryGenericEntityAdapter,
    InMemoryRawEventRepo,
    RecordingIntentPublisher,
    RecordingOutboundAdapter,
)

_T0 = datetime(2027, 1, 1, 11, 0, tzinfo=UTC)


def _conn(slug: str = "app_b") -> ConnectionSpec:
    return ConnectionSpec.create(
        slug=slug,
        name=slug.upper(),
        category=PlatformConnectionCategory.ERP,
        vendor=slug,
        protocol=ConnectionProtocol.REST,
        endpoint_url=f"https://{slug}.example.local",
        auth_type=ConnectionAuthType.NONE,
        now_utc=_T0,
    ).unwrap()


async def _ok_auth(_conn: ConnectionSpec) -> Result[Mapping[str, str], DomainError]:
    return Result.ok({})


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_processor_defers_when_parent_entity_not_synced() -> None:
    parent_adapter = InMemoryGenericEntityAdapter(
        entity_type="PARENT_SITE", natural_key_field="site_code"
    )
    child_adapter = InMemoryGenericEntityAdapter(
        entity_type="WIDGET",
        natural_key_field="widget_code",
        parent_entity_type="PARENT_SITE",
        parent_key_field="site_code",
        parent_target_field="site_external_id",
    )
    target_conn = _conn("app_b")
    gem_repo = InMemoryGlobalEntityMapRepository()
    ledger = InMemoryDeliveryExecutor()
    http_adapter = RecordingOutboundAdapter()
    proc = EntityOutboundSyncProcessor(
        registry=build_syncable_entity_registry((parent_adapter, child_adapter)),
        gem_repo=gem_repo,
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo((target_conn,))),
        delivery_executor=ledger,
        http_adapter=http_adapter,
        auth_headers_resolver=_ok_auth,
        clock=lambda: _T0,
    )

    intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_01",
        group_id="ig_grp_w1",
        entity_type="WIDGET",
        natural_key="W-100",
        operation=GemOperation.CREATE,
        source_connection_id="conn_a",
        target_connection_id=target_conn.id,
        target_app_slug="app_b",
        target_external_entity="Widget",
        target_external_id=None,
        canonical_fields={"widget_code": "W-100", "site_code": "SITE-9"},
        projected_hash="a" * 64,
        origin_trace_id="ig_trc_10",
        source_updated_at_utc=_T0,
        parent_ref=ParentEntityRef(
            entity_type="PARENT_SITE",
            natural_key="SITE-9",
            target_field_name="site_external_id",
            display_label="Parent Site",
        ),
    )

    outcome = await proc.dispatch_intent(intent)
    assert outcome.status is GemSyncStatus.FAILED
    assert outcome.error_code == EntitySyncErrorCode.PARENT_ENTITY_NOT_SYNCED.value
    assert outcome.requires_broker_nack is False
    assert http_adapter.calls == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_processor_injects_resolved_parent_external_id() -> None:
    parent_adapter = InMemoryGenericEntityAdapter(
        entity_type="PARENT_SITE", natural_key_field="site_code"
    )
    child_adapter = InMemoryGenericEntityAdapter(
        entity_type="WIDGET",
        natural_key_field="widget_code",
        parent_entity_type="PARENT_SITE",
        parent_key_field="site_code",
        parent_target_field="site_external_id",
    )
    target_conn = _conn("app_b")
    gem_repo = InMemoryGlobalEntityMapRepository()
    ledger = InMemoryDeliveryExecutor()
    http_adapter = RecordingOutboundAdapter()

    # Seed parent in adapter + target GEM entry
    from entity_sync import EntityCrudInboundCommand

    parent_cmd = EntityCrudInboundCommand(
        entity_type="PARENT_SITE",
        connection_id="conn_a",
        app_slug="app_a",
        external_entity="Site",
        external_id="SITE-A-9",
        natural_key="SITE-9",
        operation=GemOperation.CREATE,
        payload={"site_code": "SITE-9", "name": "Main Site"},
        source_updated_at_utc=_T0,
        trace_id="ig_trc_parent",
    )
    await parent_adapter.upsert_inbound(
        parent_cmd, group_id="ig_grp_site9", now_utc=_T0, existing_id=None
    )
    await gem_repo.upsert(
        GlobalEntityMapEntry.create(
            group_id="ig_grp_site9",
            entity_type="PARENT_SITE",
            canonical_row_id="ig_rec_site_b",
            connection_id=target_conn.id,
            external_system="app_b",
            external_entity="Site",
            external_id="B-SITE-999",
            natural_key="SITE-9",
            sync_status=GemSyncStatus.SYNCED,
            now_utc=_T0,
        ).unwrap()
    )

    proc = EntityOutboundSyncProcessor(
        registry=build_syncable_entity_registry((parent_adapter, child_adapter)),
        gem_repo=gem_repo,
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo((target_conn,))),
        delivery_executor=ledger,
        http_adapter=http_adapter,
        auth_headers_resolver=_ok_auth,
        clock=lambda: _T0,
    )
    intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_01",
        group_id="ig_grp_w1",
        entity_type="WIDGET",
        natural_key="W-100",
        operation=GemOperation.CREATE,
        source_connection_id="conn_a",
        target_connection_id=target_conn.id,
        target_app_slug="app_b",
        target_external_entity="Widget",
        target_external_id=None,
        canonical_fields={"widget_code": "W-100", "site_code": "SITE-9"},
        projected_hash="b" * 64,
        origin_trace_id="ig_trc_11",
        source_updated_at_utc=_T0,
        parent_ref=ParentEntityRef(
            entity_type="PARENT_SITE",
            natural_key="SITE-9",
            target_field_name="site_external_id",
            display_label="Parent Site",
        ),
    )

    outcome = await proc.dispatch_intent(intent)
    assert outcome.status is GemSyncStatus.SYNCED
    assert outcome.requires_broker_nack is False
    assert len(http_adapter.calls) == 1
    assert http_adapter.calls[0].payload["site_external_id"] == "B-SITE-999"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_outbound_processor_marks_failed_without_nack_on_target_auth_401() -> None:
    adapter = InMemoryGenericEntityAdapter()
    target_conn = _conn("app_b")
    gem_repo = InMemoryGlobalEntityMapRepository()
    ledger = InMemoryDeliveryExecutor()
    http_adapter = RecordingOutboundAdapter(
        fail_with=AuthenticationError(
            code="UPSTREAM_UNAUTHORIZED",
            message="401 Unauthorized from target",
        )
    )
    proc = EntityOutboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        connection_repo=cast(ConnectionRepositoryPort, InMemoryConnectionRepo((target_conn,))),
        delivery_executor=ledger,
        http_adapter=http_adapter,
        auth_headers_resolver=_ok_auth,
        clock=lambda: _T0,
    )
    intent = EntitySyncOutboundIntent.create(
        route_id="ig_esr_02",
        group_id="ig_grp_w2",
        entity_type="WIDGET",
        natural_key="W-200",
        operation=GemOperation.CREATE,
        source_connection_id="conn_a",
        target_connection_id=target_conn.id,
        target_app_slug="app_b",
        target_external_entity="Widget",
        target_external_id=None,
        canonical_fields={"widget_code": "W-200", "name": "Locked"},
        projected_hash="c" * 64,
        origin_trace_id="ig_trc_12",
        source_updated_at_utc=_T0,
    )
    outcome = await proc.dispatch_intent(intent)
    assert outcome.status is GemSyncStatus.FAILED
    assert outcome.requires_broker_nack is False


@pytest.mark.unit
@pytest.mark.asyncio
async def test_inbound_stream_handler_scrubs_secrets_in_raw_audit() -> None:
    adapter = InMemoryGenericEntityAdapter()
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    await route_repo.upsert_route(
        EntitySyncRoute.create(
            name="a-to-b",
            entity_type="WIDGET",
            source_connection_id="conn_a",
            target_connection_id="conn_b",
            sync_direction=SyncDirection.ONE_WAY,
            allowed_operations=(GemOperation.CREATE,),
            now_utc=_T0,
        ).unwrap()
    )
    raw_repo = InMemoryRawEventRepo()
    pub = RecordingIntentPublisher()
    proc = EntityInboundSyncProcessor(
        registry=build_syncable_entity_registry((adapter,)),
        gem_repo=gem_repo,
        route_repo=route_repo,
        intent_publisher=pub,
        clock=lambda: _T0,
    )
    handler = EntitySyncInboundStreamHandler(
        inbound_processor=proc,
        raw_event_repo=cast(RawEventAuditRepositoryPort, raw_repo),
        clock=lambda: _T0,
    )
    wire = json.dumps(
        {
            "entity_type": "WIDGET",
            "connection_id": "conn_a",
            "app_slug": "app_a",
            "external_entity": "Widget",
            "external_id": "A-900",
            "natural_key": "W-900",
            "operation": "CREATE",
            "payload": {
                "widget_code": "W-900",
                "name": "Secure",
                "api_secret": "super-secret-value",
            },
            "source_updated_at_utc": _T0.isoformat(),
            "trace_id": "ig_trc_stream_1",
        }
    ).encode("utf-8")
    msg = ReceivedMessage(
        topic="integrena.entity_sync.inbound",
        ack_token="tok-1",
        key="W-900",
        payload_bytes=wire,
        headers={},
        timestamp_utc=_T0,
        message_id="msg-1",
    )
    disposition = await handler.handle_batch((msg,))
    assert disposition.verdict_for(msg) is ConsumerVerdict.ACK
    assert len(raw_repo.events) >= 1
    dumped = json.dumps(raw_repo.events[0].request_payload_json)
    assert "super-secret-value" not in dumped
