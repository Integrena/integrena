"""4-App GridTwin ASGI harness for live end-to-end Hub-and-Spoke Consumer 2-Way CRUD tests."""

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
from energy.domain.models import EnergyEntity
from energy.use_cases.entity_sync.contracts import ENTITY_SYNC_INBOUND_TOPIC
from energy.use_cases.entity_sync.inbound_processor import ConsumerInboundSyncProcessor
from energy.use_cases.entity_sync.initial_push_workflow import ConsumerInitialPushActivities
from energy.use_cases.entity_sync.outbound_adapters import build_consumer_outbound_adapters
from energy.use_cases.entity_sync.outbound_processor import ConsumerOutboundSyncProcessor
from energy.use_cases.entity_sync.wiring import (
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundStreamHandler,
)
from entity_map import ConflictPolicy, EntitySyncRoute, GemOperation, SyncDirection
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from gridtwin.systems.cis.sap_isu.server import create_sap_isu_simulator_app
from gridtwin.systems.common.entity_crud_routes import (
    EntityCrudStore,
    MultiHostAsgiHttpClient,
    create_entity_crud_app,
)
from gridtwin.systems.mdm.oracle.server import create_oracle_mdm_simulator_app
from gridtwin.systems.oms.core.server import create_oms_core_simulator_app
from pubsub.domain import BatchDisposition, ReceivedMessage
from seedwork import JsonDict

from ._entity_sync_fakes import (
    FIXED_NOW,
    ConnectionDirectory,
    InMemoryGridTwinConsumerRepo,
    InMemoryGridTwinDeliveryExecutor,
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
    consumers: InMemoryGridTwinConsumerRepo
    gem: InMemoryGlobalEntityMapRepository
    routes: InMemoryEntitySyncRouteRepository
    delivery: InMemoryGridTwinDeliveryExecutor
    topic_queue: TopicQueuePublisher
    inbound_processor: ConsumerInboundSyncProcessor
    outbound_processor: ConsumerOutboundSyncProcessor
    inbound_stream: EntitySyncInboundStreamHandler
    outbound_stream: EntitySyncOutboundStreamHandler
    initial_push_activities: ConsumerInitialPushActivities
    clock_now: list[datetime]

    async def push_inbound_and_deliver(
        self, payload: JsonDict
    ) -> tuple[BatchDisposition, BatchDisposition]:
        msg = ReceivedMessage(
            topic=ENTITY_SYNC_INBOUND_TOPIC,
            ack_token=f"in_tok_{payload.get('trace_id', 'x')}",
            key=str(payload.get("account_number", "")),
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
    """Construct all 4 real GridTwin FastAPI apps and wire them to the production entity_sync engine."""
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
    inbound = ConsumerInboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=topic_queue,
        app_slug_by_connection_id=APP_SLUGS,
        clock=lambda: clock_now[0],
    )
    outbound = ConsumerOutboundSyncProcessor(
        consumer_repo=consumers,
        gem_repo=gem,
        connection_repo=conns,
        delivery_executor=delivery,
        adapters=build_consumer_outbound_adapters(http_client),
        clock=lambda: clock_now[0],
    )
    return GridTwinEntitySyncHarness(
        http_client=http_client,
        sap_store=cast("EntityCrudStore", sap_app.state.consumer_crud_store),
        mdm_store=cast("EntityCrudStore", mdm_app.state.consumer_crud_store),
        oms_store=cast("EntityCrudStore", oms_app.state.consumer_crud_store),
        portal_store=portal_store,
        consumers=consumers,
        gem=gem,
        routes=routes,
        delivery=delivery,
        topic_queue=topic_queue,
        inbound_processor=inbound,
        outbound_processor=outbound,
        inbound_stream=EntitySyncInboundStreamHandler(inbound_processor=inbound),
        outbound_stream=EntitySyncOutboundStreamHandler(outbound_processor=outbound),
        initial_push_activities=ConsumerInitialPushActivities(
            consumer_repo=consumers,
            gem_repo=gem,
            route_repo=routes,
            outbound_processor=outbound,
            clock=lambda: clock_now[0],
        ),
        clock_now=clock_now,
    )
