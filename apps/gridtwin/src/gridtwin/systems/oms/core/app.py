"""OMS Core FastAPI simulator app factory and state models."""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, Response

from gridtwin.chaos import ChaosEngine, ChaosPolicy
from gridtwin.domain.ports import CorrelationLane
from gridtwin.systems.common.correlation_tracker import CorrelationTracker
from gridtwin.systems.common.discovery_routes import (
    BoundedRingBuffer,
    attach_component_health_route,
)
from gridtwin.systems.common.entity_crud_routes import mount_entity_crud_routes
from gridtwin.systems.common.http_parsing import (
    IDEMPOTENCY_KEY_HEADER,
    IdempotencyTracker,
    evaluate_rest_chaos_response,
    parse_iso_utc,
    parse_json_object,
)


@dataclass(frozen=True)
class OmsOutageBatchRecord:
    """Recorded OMS real-time outage alert batch with end-to-end detection latency telemetry."""

    ack_id: str
    idempotency_key: str
    cluster_ref_id: str | None
    outage_count: int
    received_at_utc: datetime
    detection_latencies_ms: tuple[float, ...]
    max_detection_latency_ms: float


@dataclass
class OmsCoreSimulatorState:
    """Inspectable per-instance state for OMS Core simulator with O(1) bounded memory."""

    chaos: ChaosEngine = field(default_factory=ChaosEngine)
    idempotency: IdempotencyTracker = field(default_factory=IdempotencyTracker)
    oms_batches: BoundedRingBuffer[OmsOutageBatchRecord] = field(default_factory=BoundedRingBuffer)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _total_outages_received: int = field(default=0, init=False)
    _max_detection_latency_ms: float = field(default=0.0, init=False)

    def record_batch(self, batch: OmsOutageBatchRecord) -> None:
        self.oms_batches.append(batch)
        with self._lock:
            self._total_outages_received += batch.outage_count
            if batch.max_detection_latency_ms > self._max_detection_latency_ms:
                self._max_detection_latency_ms = batch.max_detection_latency_ms

    @property
    def total_oms_outages_received(self) -> int:
        with self._lock:
            return self._total_outages_received

    @property
    def max_detection_latency_ms(self) -> float:
        with self._lock:
            return self._max_detection_latency_ms

    @property
    def duplicate_delivery_attempts(self) -> int:
        return self.idempotency.duplicate_attempts

    def reset_counters(self) -> None:
        self.oms_batches.clear()
        with self._lock:
            self._total_outages_received = 0
            self._max_detection_latency_ms = 0.0


def create_oms_core_simulator_app(
    *,
    chaos_policy: ChaosPolicy | None = None,
    correlation_tracker: CorrelationTracker | None = None,
    clock: Callable[[], datetime] | None = None,
) -> tuple[FastAPI, OmsCoreSimulatorState]:
    """Build a standalone FastAPI ASGI simulator for OMS outage alert reception."""
    state = OmsCoreSimulatorState(chaos=ChaosEngine(chaos_policy))
    resolved_clock = clock or (lambda: datetime.now(UTC))
    app = FastAPI(title="Integrena OMS Core Simulator")
    attach_component_health_route(app, component_id="oms_core", chaos=state.chaos)

    @app.post("/oms/v1/outages")
    async def receive_oms_outages(
        request: Request,
        idempotency_key: str = Header(default="", alias=IDEMPOTENCY_KEY_HEADER),
    ) -> Response:
        fault = evaluate_rest_chaos_response(state.chaos, vendor_label="oms".upper())
        if fault is not None:
            return fault

        now_utc = resolved_clock().astimezone(UTC)
        body_res = await parse_json_object(request)
        if body_res.is_err:
            return body_res.unwrap_err()
        body = body_res.unwrap()

        raw_outages = body.get("outages")
        if not isinstance(raw_outages, list):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_OUTAGES",
                    "message": "Field 'outages' must be a JSON array.",
                },
            )
        latencies: list[float] = []
        for idx, item in enumerate(raw_outages):
            if not isinstance(item, dict):
                return JSONResponse(
                    status_code=400,
                    content={
                        "error": "INVALID_OUTAGE_ITEM",
                        "message": f"outages[{idx}] must be a JSON object.",
                    },
                )
            if "detectedAtUtc" in item:
                ts_res = parse_iso_utc(
                    item.get("detectedAtUtc"), field_name=f"outages[{idx}].detectedAtUtc"
                )
                if ts_res.is_err:
                    return ts_res.unwrap_err()
                delta_ms = max(0.0, (now_utc - ts_res.unwrap()).total_seconds() * 1000.0)
                latencies.append(delta_ms)

        cluster_raw = body.get("clusterRefId")
        if cluster_raw is not None and not isinstance(cluster_raw, str):
            return JSONResponse(
                status_code=400,
                content={
                    "error": "INVALID_CLUSTER_REF_ID",
                    "message": "Field 'clusterRefId' must be a string or null.",
                },
            )

        reservation = await state.idempotency.reserve(
            idempotency_key=idempotency_key, prefix="oms-ack"
        )
        corr_id = (
            request.headers.get("x-correlation-id", "").strip()
            or str(body.get("correlationId") or "").strip()
            or (cluster_raw or "")
        )
        trace_id = request.headers.get("x-trace-id", "").strip() or None
        max_lat = max(latencies) if latencies else None
        if reservation.is_duplicate:
            if correlation_tracker is not None:
                correlation_tracker.record_received(
                    corr_id,
                    component_id="oms_core",
                    lane=CorrelationLane.OUTAGE,
                    recorded_at_utc=now_utc,
                    trace_id=trace_id,
                    idempotency_key=idempotency_key,
                    latency_ms=max_lat,
                    is_duplicate=True,
                )
            return JSONResponse(
                status_code=200,
                content={"ackId": reservation.ack_id, "duplicate": True},
            )

        try:
            state.record_batch(
                OmsOutageBatchRecord(
                    ack_id=reservation.ack_id,
                    idempotency_key=idempotency_key,
                    cluster_ref_id=cluster_raw,
                    outage_count=len(raw_outages),
                    received_at_utc=now_utc,
                    detection_latencies_ms=tuple(latencies),
                    max_detection_latency_ms=max_lat or 0.0,
                )
            )
            if correlation_tracker is not None:
                correlation_tracker.record_received(
                    corr_id,
                    component_id="oms_core",
                    lane=CorrelationLane.OUTAGE,
                    recorded_at_utc=now_utc,
                    trace_id=trace_id,
                    idempotency_key=idempotency_key,
                    latency_ms=max_lat,
                    is_duplicate=False,
                )
            await state.idempotency.commit(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
        except BaseException:
            await state.idempotency.release_on_failure(
                idempotency_key=idempotency_key,
                ack_id=reservation.ack_id,
                generation=reservation.generation,
            )
            raise

        return JSONResponse(
            status_code=202,
            content={"ackId": reservation.ack_id, "accepted": len(raw_outages)},
        )

    @app.get("/twin/stats")
    async def stats() -> JSONResponse:
        return JSONResponse(
            status_code=200,
            content={
                "component": "oms_core",
                "batches": state.oms_batches.total_count,
                "outages_received": state.total_oms_outages_received,
                "max_detection_latency_ms": round(state.max_detection_latency_ms, 3),
                "duplicate_delivery_attempts": state.duplicate_delivery_attempts,
                "chaos": state.chaos.snapshot_counts(),
            },
        )

    for attr, path, prefix in (
        ("consumer_crud_store", "/api/v1/customers", "OMS-CUST"),
        ("meter_crud_store", "/api/v1/meters", "OMS-MTR"),
        ("service_order_crud_store", "/api/v1/service-orders", "OMS-SO"),
        ("work_order_crud_store", "/api/v1/work-orders", "OMS-WO"),
        ("premise_crud_store", "/api/v1/premises", "OMS-PRM"),
        ("service_point_crud_store", "/api/v1/service-points", "OMS-SP"),
        ("grid_topology_crud_store", "/api/v1/grid-topology", "OMS-TOPO"),
    ):
        setattr(
            app.state,
            attr,
            mount_entity_crud_routes(app, app_slug="oms", base_path=path, id_prefix=prefix),
        )

    return app, state
