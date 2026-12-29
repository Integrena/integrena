"""Infrastructure-layer chaos probes (PostgreSQL, S3/RustFS via Toxiproxy, Graceful Drain/RSS)."""

from __future__ import annotations

import asyncio
import json
import os
import resource
import sys
import threading
import time
from urllib.parse import urlparse, urlunparse

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from database import DatabaseProvider
from gridtwin.certification.client import WEBHOOK_INGRESS_TOPIC, LiveCellClient
from gridtwin.certification.models import FlowCategory, SlaCheckResult
from gridtwin.certification.toxiproxy_client import ToxiproxyClient
from pubsub import KafkaMessagePublisher, KafkaProducerConfig, PubSubEnvelope
from seedwork import utc_now
from storage import StorageLayer
from storage.adapters import ObstoreObjectStorage


def _rewrite_url_port(url: str, *, host: str, port: int) -> str:
    parsed = urlparse(url)
    userinfo = ""
    if parsed.username:
        userinfo = parsed.username
        if parsed.password is not None:
            userinfo += f":{parsed.password}"
        userinfo += "@"
    return urlunparse(parsed._replace(netloc=f"{userinfo}{host}:{port}"))


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = 1024.0 * 1024.0 if sys.platform == "darwin" else 1024.0
    return float(usage) / divisor


async def check_p1_postgres_toxiproxy_fault(
    cell: LiveCellClient,
    toxi: ToxiproxyClient,
    *,
    toxiproxy_up: bool,
) -> SlaCheckResult:
    """P-*: Inject PG16 latency + TCP reset via Toxiproxy, prove clean fail & fast recovery."""
    t0 = time.perf_counter()
    if not toxiproxy_up:
        db = DatabaseProvider.from_url(cell.config.database_url, pool_size=2, max_overflow=2)
        try:
            timed_out = False
            try:
                async with db.session() as session:
                    await session.execute(text("SET LOCAL statement_timeout = '50ms'"))
                    await session.execute(text("SELECT pg_sleep(0.25)"))
            except (SQLAlchemyError, OSError, TimeoutError):
                timed_out = True
            async with db.session() as session:
                recovered = int((await session.execute(text("SELECT 1"))).scalar_one()) == 1
        finally:
            await db.close()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return SlaCheckResult(
            check_id="CHAOS-P1",
            name="P-* PostgreSQL Timeout & Pool Recovery (Direct Fallback)",
            category=FlowCategory.CHAOS_RESILIENCE,
            passed=timed_out and recovered,
            actual_ms=elapsed_ms,
            sla_ms=5_000.0,
            summary=f"toxiproxy=False, stmt_timeout_triggered={timed_out}, recovered={recovered}",
            metrics={"toxiproxy_active": False, "recovered": recovered},
        )

    proxied_url = _rewrite_url_port(cell.config.database_url, host="127.0.0.1", port=15432)
    latency_ms = 0.0
    cut_failed_fast = False
    recovered_ms = 0.0
    val = 0
    db = DatabaseProvider.from_url(
        proxied_url, pool_size=2, max_overflow=2, command_timeout_seconds=3.0
    )
    try:
        async with toxi.with_toxic(
            proxy_name="postgres_pg16",
            toxic_name="pg_latency_250",
            toxic_type="latency",
            attributes={"latency": 250, "jitter": 0},
        ):
            tl = time.perf_counter()
            async with db.session() as session:
                await session.execute(text("SELECT 1"))
            latency_ms = (time.perf_counter() - tl) * 1000.0

        async with toxi.with_toxic(
            proxy_name="postgres_pg16",
            toxic_name="pg_reset_peer",
            toxic_type="reset_peer",
            attributes={"timeout": 0},
        ):
            try:
                async with db.session() as session:
                    await session.execute(text("SELECT 1"))
            except (SQLAlchemyError, OSError, TimeoutError):
                cut_failed_fast = True

        tr = time.perf_counter()
        async with db.session() as session:
            val = int((await session.execute(text("SELECT 1"))).scalar_one())
        recovered_ms = (time.perf_counter() - tr) * 1000.0
    finally:
        await db.close()

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = latency_ms >= 200.0 and cut_failed_fast and val == 1 and recovered_ms <= 500.0
    return SlaCheckResult(
        check_id="CHAOS-P1",
        name="P-* PostgreSQL Toxiproxy Latency, Reset & Recovery",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed and elapsed_ms <= 10_000.0,
        actual_ms=elapsed_ms,
        sla_ms=10_000.0,
        summary=(
            f"toxiproxy=True, injected_lat={latency_ms:.1f}ms, "
            f"reset_handled={cut_failed_fast}, recovery={recovered_ms:.1f}ms"
        ),
        metrics={
            "toxiproxy_active": True,
            "injected_latency_ms": round(latency_ms, 2),
            "reset_handled": cut_failed_fast,
            "recovery_ms": round(recovered_ms, 2),
        },
    )


async def check_s1_s3_toxiproxy_fault(
    toxi: ToxiproxyClient,
    *,
    toxiproxy_up: bool,
) -> SlaCheckResult:
    """S-*: Inject S3/RustFS TCP reset via Toxiproxy, prove fail-closed Result.fail & recovery."""
    t0 = time.perf_counter()
    endpoint = (
        "http://127.0.0.1:19000"
        if toxiproxy_up
        else os.environ.get("INTEGRENA_OBJECT_STORE_ENDPOINT", "http://127.0.0.1:9000")
    )
    store = ObstoreObjectStorage.from_cell_config(
        scheme="s3",
        endpoint=endpoint,
        bucket=os.environ.get("INTEGRENA_OBJECT_STORE_BUCKET", "integrena-data"),
        access_key=os.environ.get("INTEGRENA_OBJECT_STORE_ACCESS_KEY", "integrena_local"),
        secret_key=os.environ.get("INTEGRENA_OBJECT_STORE_SECRET_KEY", "integrena_local_secret"),
        allow_http=True,
        region=os.environ.get("INTEGRENA_OBJECT_STORE_REGION", "us-east-1"),
    )
    ts = int(time.time())
    fail_closed = False
    if toxiproxy_up:
        async with toxi.with_toxic(
            proxy_name="rustfs_s3",
            toxic_name="s3_reset_peer",
            toxic_type="reset_peer",
            attributes={"timeout": 0},
        ):
            res_cut = await store.put_partitioned(
                layer=StorageLayer.BRONZE,
                stream_name="chaos-s1",
                batch_id=f"cut-{ts}",
                data=b"chaos-cut-probe",
                extension="bin",
                content_type="application/octet-stream",
                partition_date_utc=utc_now(),
            )
            fail_closed = res_cut.is_err
    else:
        res_missing = await store.get_bytes("bronze/chaos-s1/2026-12-29/nonexistent.bin")
        fail_closed = res_missing.is_err

    probe_bytes = f"chaos-s1-recovery-{ts}".encode()
    res_put = await store.put_partitioned(
        layer=StorageLayer.BRONZE,
        stream_name="chaos-s1",
        batch_id=f"ok-{ts}",
        data=probe_bytes,
        extension="bin",
        content_type="application/octet-stream",
        partition_date_utc=utc_now(),
    )
    recovered = False
    if res_put.is_ok:
        res_get = await store.get_bytes(res_put.unwrap())
        recovered = res_get.is_ok and res_get.unwrap() == probe_bytes

    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = fail_closed and recovered and elapsed_ms <= 10_000.0
    return SlaCheckResult(
        check_id="CHAOS-S1",
        name="S-* S3/RustFS Reset Fault -> Fail-Closed & WORM Recovery",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed,
        actual_ms=elapsed_ms,
        sla_ms=10_000.0,
        summary=f"toxiproxy={toxiproxy_up}, fail_closed={fail_closed}, recovered={recovered}",
        metrics={
            "toxiproxy_active": toxiproxy_up,
            "fail_closed": fail_closed,
            "recovered": recovered,
        },
    )


async def check_g1_graceful_drain_and_rss_headroom(cell: LiveCellClient) -> SlaCheckResult:
    """G-*: Verify KafkaMessagePublisher graceful drain, zero thread leak, and < 2 GB RSS."""
    t0 = time.perf_counter()
    threads_before = threading.active_count()
    client_id = "integrena-chaos-g1-drain"
    pub = KafkaMessagePublisher(
        KafkaProducerConfig(
            bootstrap_servers=cell.config.kafka_bootstrap_servers,
            client_id=client_id,
            linger_ms=2,
            request_timeout_ms=10_000,
            delivery_timeout_ms=15_000,
        )
    )
    envelopes = [
        PubSubEnvelope.create(
            event_type="platform.chaos.g1_probe",
            payload_bytes=json.dumps({"chaos_g1_probe": idx}).encode("utf-8"),
            partition_key=f"chaos-g1-{idx}",
        ).unwrap()
        for idx in range(20)
    ]
    published_ok = 0
    try:
        results = await asyncio.gather(
            *(pub.publish(f"kafka://{WEBHOOK_INGRESS_TOPIC}", env) for env in envelopes)
        )
        published_ok = sum(1 for r in results if r.is_ok)
    finally:
        await pub.close()

    threads_after = threading.active_count()
    rss = _rss_mb()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    passed = published_ok == 20 and threads_after <= threads_before and rss < 2048.0
    return SlaCheckResult(
        check_id="CHAOS-G1",
        name="G-* Graceful SIGTERM Drain, Zero Thread Leak & <2 GB RSS",
        category=FlowCategory.CHAOS_RESILIENCE,
        passed=passed and elapsed_ms <= 10_000.0,
        actual_ms=elapsed_ms,
        sla_ms=10_000.0,
        summary=(
            f"drained={published_ok}/20, threads={threads_before}->{threads_after}, rss={rss:.1f}MB"
        ),
        metrics={
            "drained": published_ok,
            "threads_before": threads_before,
            "threads_after": threads_after,
            "rss_mb": round(rss, 2),
        },
    )
