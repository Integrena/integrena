"""4-App GridTwin ASGI harness for live end-to-end multi-entity Hub-and-Spoke 2-Way CRUD tests."""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import datetime
from typing import cast

from connections import (
    ConnectionAuthType,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
)
from energy.domain.models import (
    EnergyEntity,
    MeterAssetRepositoryPort,
    ServiceOrderRepositoryPort,
    WorkOrderRepositoryPort,
)
from energy.use_cases.consumer_sync.adapter import ConsumerSyncAdapter
from energy.use_cases.meter_asset_sync.adapter import MeterAssetSyncAdapter
from energy.use_cases.service_order_sync.adapter import ServiceOrderSyncAdapter
from energy.use_cases.work_order_sync.adapter import WorkOrderSyncAdapter
from entity_map import ConflictPolicy, EntitySyncRoute, GemOperation, SyncDirection
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from entity_sync import (
    ENTITY_SYNC_INBOUND_TOPIC,
    EntityInboundSyncProcessor,
    EntityInitialPushActivities,
    EntityOutboundSyncProcessor,
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundStreamHandler,
    HttpEntityOutboundAdapter,
    build_syncable_entity_registry,
)
from gridtwin.benchmarks.in_memory_stores import InMemoryMeterAssetStore
from gridtwin.systems.cis.sap_isu.server import create_sap_isu_simulator_app
from gridtwin.systems.common.entity_crud_routes import (
    EntityCrudStore,
    MultiHostAsgiHttpClient,
    create_entity_crud_app,
)
from gridtwin.systems.mdm.oracle.server import create_oracle_mdm_simulator_app
from gridtwin.systems.oms.core.server import create_oms_core_simulator_app
from http_client import HttpClientPort
from pubsub.domain import BatchDisposition, ReceivedMessage
from seedwork import JsonDict

from ._entity_sync_fakes import (
    FIXED_NOW,
    ConnectionDirectory,
    InMemoryGridTwinConsumerRepo,
    InMemoryGridTwinDeliveryExecutor,
    InMemoryGridTwinServiceOrderRepo,
    InMemoryGridTwinWorkOrderRepo,
    TopicQueuePublisher,
)

SAP_CONN_ID = "ig_con_gt_sap_isu"
MDM_CONN_ID = "ig_con_gt_oracle_mdm"
OMS_CONN_ID = "ig_con_gt_oms"
PORTAL_CONN_ID = "ig_con_gt_consumer_portal"

SAP_ORIGIN = "https://sap-isu.gridtwin.local"
MDM_ORIGIN = "https://oracle-mdm.gridtwin.local"
OMS_ORIGIN = "https://oms.gridtwin.local"
PORTAL_ORIGIN = "https://consumer-portal.gridtwin.local"

APP_SLUGS: dict[str, str] = {
    SAP_CONN_ID: "sap_isu",
    MDM_CONN_ID: "oracle_mdm",
    OMS_CONN_ID: "oms",
    PORTAL_CONN_ID: "consumer_portal",
}


def _conn(conn_id: str, slug: str, name: str, origin: str) -> ConnectionSpec:
    spec = ConnectionSpec.create(
        slug=slug,
        name=name,
        category="CIS_ERP",
        vendor=slug,
        protocol=ConnectionProtocol.REST,
        endpoint_url=origin,
        auth_type=ConnectionAuthType.NONE,
        now_utc=FIXED_NOW,
    ).unwrap()
    return replace(spec, id=conn_id)


@dataclass
class GridTwinEntitySyncHarness:
    """Live 4-app GridTwin ASGI testbed wiring SAP IS-U, Oracle MDM, OMS, and Consumer Portal."""

    http_client: MultiHostAsgiHttpClient
    sap_store: EntityCrudStore
    mdm_store: EntityCrudStore
    oms_store: EntityCrudStore
    portal_store: EntityCrudStore
    sap_meter_store: EntityCrudStore
    mdm_meter_store: EntityCrudStore
    oms_meter_store: EntityCrudStore
    sap_service_order_store: EntityCrudStore
    mdm_service_order_store: EntityCrudStore
    oms_service_order_store: EntityCrudStore
    sap_work_order_store: EntityCrudStore
    oms_work_order_store: EntityCrudStore
    consumers: InMemoryGridTwinConsumerRepo
    meters: InMemoryMeterAssetStore
    service_orders: InMemoryGridTwinServiceOrderRepo
    work_orders: InMemoryGridTwinWorkOrderRepo
    gem: InMemoryGlobalEntityMapRepository
    routes: InMemoryEntitySyncRouteRepository
    delivery: InMemoryGridTwinDeliveryExecutor
    topic_queue: TopicQueuePublisher
    inbound_processor: EntityInboundSyncProcessor
    outbound_processor: EntityOutboundSyncProcessor
    inbound_stream: EntitySyncInboundStreamHandler
    outbound_stream: EntitySyncOutboundStreamHandler
    initial_push_activities: EntityInitialPushActivities
    clock_now: list[datetime]

    async def push_inbound_and_deliver(
        self, payload: JsonDict
    ) -> tuple[BatchDisposition, BatchDisposition]:
        msg = ReceivedMessage(
            topic=ENTITY_SYNC_INBOUND_TOPIC,
            ack_token=f"in_tok_{payload.get('trace_id', 'x')}",
            key=str(payload.get("natural_key", "")),
            payload_bytes=json.dumps(payload).encode("utf-8"),
            headers={},
            timestamp_utc=self.clock_now[0],
            message_id=str(payload.get("trace_id", "msg")),
        )
        in_disp = await self.inbound_stream.handle_batch((msg,))
        out_msgs = self.topic_queue.drain()
        out_disp = await self.outbound_stream.handle_batch(out_msgs)
        return in_disp, out_disp

    async def aclose(self) -> None:
        await self.http_client.aclose()


async def build_gridtwin_entity_sync_harness() -> GridTwinEntitySyncHarness:
    """Construct all 4 real GridTwin FastAPI apps wired to the platform entity_sync engine."""
    sap_app, _ = create_sap_isu_simulator_app()
    mdm_app, _ = create_oracle_mdm_simulator_app()
    oms_app, _ = create_oms_core_simulator_app()
    portal_app, portal_store = create_entity_crud_app(
        app_slug="consumer_portal", base_path="/api/v1/users", id_prefix="PORTAL-U"
    )
    http_client = MultiHostAsgiHttpClient(
        {
            SAP_ORIGIN: sap_app,
            MDM_ORIGIN: mdm_app,
            OMS_ORIGIN: oms_app,
            PORTAL_ORIGIN: portal_app,
        }
    )
    consumers = InMemoryGridTwinConsumerRepo()
    meters = InMemoryMeterAssetStore()
    service_orders = InMemoryGridTwinServiceOrderRepo()
    work_orders = InMemoryGridTwinWorkOrderRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    delivery = InMemoryGridTwinDeliveryExecutor()
    topic_queue = TopicQueuePublisher()
    clock_now = [FIXED_NOW]

    for route_name, target_id, direction, policy, owners in (
        ("SAP -> Oracle MDM", MDM_CONN_ID, SyncDirection.ONE_WAY, ConflictPolicy.PRIMARY_WINS, {}),
        ("SAP -> OMS", OMS_CONN_ID, SyncDirection.ONE_WAY, ConflictPolicy.PRIMARY_WINS, {}),
        (
            "SAP <-> Consumer Portal",
            PORTAL_CONN_ID,
            SyncDirection.TWO_WAY,
            ConflictPolicy.FIELD_OWNERSHIP,
            {"tariff_category": SAP_CONN_ID, "full_name": SAP_CONN_ID, "phone": PORTAL_CONN_ID},
        ),
    ):
        await routes.upsert_route(
            EntitySyncRoute.create(
                name=route_name,
                entity_type=EnergyEntity.CONSUMER.value,
                source_connection_id=SAP_CONN_ID,
                target_connection_id=target_id,
                sync_direction=direction,
                allowed_operations=(GemOperation.CREATE, GemOperation.UPDATE, GemOperation.DELETE),
                synced_fields=("account_number", "full_name", "tariff_category", "phone", "email"),
                conflict_policy=policy,
                field_owners=owners,
                now_utc=FIXED_NOW,
            ).unwrap()
        )

    for entity_type, targets, fields in (
        (
            EnergyEntity.METER_ASSET.value,
            (MDM_CONN_ID, OMS_CONN_ID),
            (
                "meter_serial",
                "service_point_code",
                "manufacturer",
                "multiplier",
                "lifecycle_status",
            ),
        ),
        (
            EnergyEntity.SERVICE_ORDER.value,
            (MDM_CONN_ID, OMS_CONN_ID),
            ("external_order_id", "service_point_id", "order_type", "status", "meter_serial"),
        ),
        (
            EnergyEntity.WORK_ORDER.value,
            (OMS_CONN_ID,),
            ("external_work_order_id", "service_point_id", "work_type", "status", "priority"),
        ),
    ):
        for target_id in targets:
            await routes.upsert_route(
                EntitySyncRoute.create(
                    name=f"SAP -> {target_id} ({entity_type})",
                    entity_type=entity_type,
                    source_connection_id=SAP_CONN_ID,
                    target_connection_id=target_id,
                    sync_direction=SyncDirection.TWO_WAY,
                    allowed_operations=(
                        GemOperation.CREATE,
                        GemOperation.UPDATE,
                        GemOperation.DELETE,
                    ),
                    synced_fields=fields,
                    conflict_policy=ConflictPolicy.LAST_WRITE_WINS,
                    now_utc=FIXED_NOW,
                ).unwrap()
            )

    registry = build_syncable_entity_registry(
        (
            ConsumerSyncAdapter(consumers),
            MeterAssetSyncAdapter(cast(MeterAssetRepositoryPort, meters)),
            ServiceOrderSyncAdapter(cast(ServiceOrderRepositoryPort, service_orders)),
            WorkOrderSyncAdapter(cast(WorkOrderRepositoryPort, work_orders)),
        )
    )
    conns = cast(
        "ConnectionRepositoryPort",
        ConnectionDirectory(
            (
                _conn(SAP_CONN_ID, "sap_isu", "GridTwin SAP IS-U", SAP_ORIGIN),
                _conn(MDM_CONN_ID, "oracle_mdm", "GridTwin Oracle MDM", MDM_ORIGIN),
                _conn(OMS_CONN_ID, "oms", "GridTwin OMS", OMS_ORIGIN),
                _conn(PORTAL_CONN_ID, "consumer_portal", "GridTwin Consumer Portal", PORTAL_ORIGIN),
            )
        ),
    )
    inbound = EntityInboundSyncProcessor(
        registry=registry,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=topic_queue,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: clock_now[0],
    )
    outbound = EntityOutboundSyncProcessor(
        registry=registry,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        http_adapter=HttpEntityOutboundAdapter(http_client=cast(HttpClientPort, http_client)),
        clock=lambda: clock_now[0],
    )
    return GridTwinEntitySyncHarness(
        http_client=http_client,
        sap_store=cast("EntityCrudStore", sap_app.state.consumer_crud_store),
        mdm_store=cast("EntityCrudStore", mdm_app.state.consumer_crud_store),
        oms_store=cast("EntityCrudStore", oms_app.state.consumer_crud_store),
        portal_store=portal_store,
        sap_meter_store=cast("EntityCrudStore", sap_app.state.meter_crud_store),
        mdm_meter_store=cast("EntityCrudStore", mdm_app.state.meter_crud_store),
        oms_meter_store=cast("EntityCrudStore", oms_app.state.meter_crud_store),
        sap_service_order_store=cast("EntityCrudStore", sap_app.state.service_order_crud_store),
        mdm_service_order_store=cast("EntityCrudStore", mdm_app.state.service_order_crud_store),
        oms_service_order_store=cast("EntityCrudStore", oms_app.state.service_order_crud_store),
        sap_work_order_store=cast("EntityCrudStore", sap_app.state.work_order_crud_store),
        oms_work_order_store=cast("EntityCrudStore", oms_app.state.work_order_crud_store),
        consumers=consumers,
        meters=meters,
        service_orders=service_orders,
        work_orders=work_orders,
        gem=gem,
        routes=routes,
        delivery=delivery,
        topic_queue=topic_queue,
        inbound_processor=inbound,
        outbound_processor=outbound,
        inbound_stream=EntitySyncInboundStreamHandler(inbound_processor=inbound),
        outbound_stream=EntitySyncOutboundStreamHandler(outbound_processor=outbound),
        initial_push_activities=EntityInitialPushActivities(
            registry=registry,
            gem_repo=gem,
            route_repo=routes,
            outbound_processor=outbound,
            clock=lambda: clock_now[0],
        ),
        clock_now=clock_now,
    )
