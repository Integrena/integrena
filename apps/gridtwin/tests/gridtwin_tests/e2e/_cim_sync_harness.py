"""4-App GridTwin ASGI harness for Premise, ServicePoint, and GridTopology CIM sync E2E tests."""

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
from energy.use_cases.grid_topology_sync.adapter import GridTopologySyncAdapter
from energy.use_cases.premise_sync.adapter import PremiseSyncAdapter
from energy.use_cases.service_point_sync.adapter import ServicePointSyncAdapter
from entity_map import ConflictPolicy, EntitySyncRoute, GemOperation, SyncDirection
from entity_map.testing import (
    InMemoryEntitySyncRouteRepository,
    InMemoryGlobalEntityMapRepository,
)
from entity_sync import (
    ENTITY_SYNC_INBOUND_TOPIC,
    EntityInboundSyncProcessor,
    EntityOutboundSyncProcessor,
    EntitySyncInboundStreamHandler,
    EntitySyncOutboundStreamHandler,
    HttpEntityOutboundAdapter,
    build_syncable_entity_registry,
)
from gridtwin.systems.cis.sap_isu.server import create_sap_isu_simulator_app
from gridtwin.systems.common.entity_crud_routes import (
    EntityCrudStore,
    MultiHostAsgiHttpClient,
)
from gridtwin.systems.gis.esri.server import EsriGisComponent
from gridtwin.systems.mdm.oracle.server import create_oracle_mdm_simulator_app
from gridtwin.systems.oms.core.server import create_oms_core_simulator_app
from gridtwin.world import UtilityAssetRegistry
from http_client import HttpClientPort
from pubsub.domain import BatchDisposition, ReceivedMessage
from seedwork import JsonDict

from ._cim_sync_fakes import (
    InMemoryGridTwinGridTopologyRepo,
    InMemoryGridTwinPremiseRepo,
    InMemoryGridTwinServicePointRepo,
)
from ._entity_sync_fakes import (
    FIXED_NOW,
    ConnectionDirectory,
    InMemoryGridTwinDeliveryExecutor,
    TopicQueuePublisher,
)

SAP_CONN_ID = "ig_con_gt_cim_sap"
MDM_CONN_ID = "ig_con_gt_cim_mdm"
OMS_CONN_ID = "ig_con_gt_cim_oms"
GIS_CONN_ID = "ig_con_gt_cim_esri"

SAP_ORIGIN = "https://sap-isu.cim.gridtwin.local"
MDM_ORIGIN = "https://oracle-mdm.cim.gridtwin.local"
OMS_ORIGIN = "https://oms.cim.gridtwin.local"
GIS_ORIGIN = "https://esri-gis.cim.gridtwin.local"

CIM_APP_SLUGS: dict[str, str] = {
    SAP_CONN_ID: "sap_isu",
    MDM_CONN_ID: "oracle_mdm",
    OMS_CONN_ID: "oms",
    GIS_CONN_ID: "esri",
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
class GridTwinCimSyncHarness:
    http_client: MultiHostAsgiHttpClient
    mdm_premise_store: EntityCrudStore
    oms_premise_store: EntityCrudStore
    mdm_sp_store: EntityCrudStore
    oms_sp_store: EntityCrudStore
    mdm_topo_store: EntityCrudStore
    oms_topo_store: EntityCrudStore
    gem: InMemoryGlobalEntityMapRepository
    topic_queue: TopicQueuePublisher
    outbound_processor: EntityOutboundSyncProcessor
    inbound_stream: EntitySyncInboundStreamHandler
    outbound_stream: EntitySyncOutboundStreamHandler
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


async def build_gridtwin_cim_sync_harness() -> GridTwinCimSyncHarness:
    sap_app, _ = create_sap_isu_simulator_app()
    mdm_app, _ = create_oracle_mdm_simulator_app()
    oms_app, _ = create_oms_core_simulator_app()
    gis_component = EsriGisComponent(registry=UtilityAssetRegistry())
    http_client = MultiHostAsgiHttpClient(
        {
            SAP_ORIGIN: sap_app,
            MDM_ORIGIN: mdm_app,
            OMS_ORIGIN: oms_app,
            GIS_ORIGIN: gis_component.app,
        }
    )
    premises = InMemoryGridTwinPremiseRepo()
    service_points = InMemoryGridTwinServicePointRepo()
    topologies = InMemoryGridTwinGridTopologyRepo()
    gem = InMemoryGlobalEntityMapRepository()
    routes = InMemoryEntitySyncRouteRepository()
    delivery = InMemoryGridTwinDeliveryExecutor()
    topic_queue = TopicQueuePublisher()
    clock_now = [FIXED_NOW]

    for entity_type, src_id, targets, direction, fields in (
        (
            EnergyEntity.PREMISE.value,
            SAP_CONN_ID,
            (MDM_CONN_ID, OMS_CONN_ID),
            SyncDirection.TWO_WAY,
            ("premise_code", "street_address", "city", "state_region", "postal_code"),
        ),
        (
            EnergyEntity.SERVICE_POINT.value,
            SAP_CONN_ID,
            (MDM_CONN_ID, OMS_CONN_ID),
            SyncDirection.TWO_WAY,
            ("service_point_code", "premise_code", "commodity_type", "lifecycle_status"),
        ),
        (
            EnergyEntity.GRID_TOPOLOGY.value,
            GIS_CONN_ID,
            (MDM_CONN_ID, OMS_CONN_ID),
            SyncDirection.ONE_WAY,
            ("service_point_code", "substation_id", "feeder_id", "transformer_id"),
        ),
    ):
        for target_id in targets:
            await routes.upsert_route(
                EntitySyncRoute.create(
                    name=f"{src_id} -> {target_id} ({entity_type})",
                    entity_type=entity_type,
                    source_connection_id=src_id,
                    target_connection_id=target_id,
                    sync_direction=direction,
                    allowed_operations=(
                        GemOperation.CREATE,
                        GemOperation.UPDATE,
                        GemOperation.DELETE,
                    ),
                    synced_fields=fields,
                    conflict_policy=ConflictPolicy.PRIMARY_WINS,
                    now_utc=FIXED_NOW,
                ).unwrap()
            )

    registry = build_syncable_entity_registry(
        (
            PremiseSyncAdapter(premises),
            ServicePointSyncAdapter(service_points),
            GridTopologySyncAdapter(topologies),
        )
    )
    conns = cast(
        "ConnectionRepositoryPort",
        ConnectionDirectory(
            (
                _conn(SAP_CONN_ID, "sap_isu", "GridTwin SAP IS-U", SAP_ORIGIN),
                _conn(MDM_CONN_ID, "oracle_mdm", "GridTwin Oracle MDM", MDM_ORIGIN),
                _conn(OMS_CONN_ID, "oms", "GridTwin OMS", OMS_ORIGIN),
                _conn(GIS_CONN_ID, "esri", "GridTwin Esri GIS", GIS_ORIGIN),
            )
        ),
    )
    inbound = EntityInboundSyncProcessor(
        registry=registry,
        gem_repo=gem,
        route_repo=routes,
        intent_publisher=topic_queue,
        app_slug_by_connection_id=CIM_APP_SLUGS,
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
    return GridTwinCimSyncHarness(
        http_client=http_client,
        mdm_premise_store=cast("EntityCrudStore", mdm_app.state.premise_crud_store),
        oms_premise_store=cast("EntityCrudStore", oms_app.state.premise_crud_store),
        mdm_sp_store=cast("EntityCrudStore", mdm_app.state.service_point_crud_store),
        oms_sp_store=cast("EntityCrudStore", oms_app.state.service_point_crud_store),
        mdm_topo_store=cast("EntityCrudStore", mdm_app.state.grid_topology_crud_store),
        oms_topo_store=cast("EntityCrudStore", oms_app.state.grid_topology_crud_store),
        gem=gem,
        topic_queue=topic_queue,
        outbound_processor=outbound,
        inbound_stream=EntitySyncInboundStreamHandler(inbound_processor=inbound),
        outbound_stream=EntitySyncOutboundStreamHandler(outbound_processor=outbound),
        clock_now=clock_now,
    )
