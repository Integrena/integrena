# Load, Chaos & Multi-Day Continuous Endurance Testing (Layer 6)

**Parent Index:** [Testing & Certification Guides](./README.md)

This guide covers proving **99.9% uptime**, **bounded memory (`< 2 GB RSS`)**, **real infrastructure fault resilience**, and **multi-day drift stability**.

---

## 1. Grafana `k6` Load Burst & 99.9% Uptime Soak

Scripts live in `apps/gridtwin/load/k6/` and are launched cleanly via `apps/gridtwin/src/gridtwin/certification/k6_runner.py` (which reads local HMAC secrets securely without hardcoding and auto-selects native `k6` or pinned `grafana/k6:0.57.0` Docker with `--network host` on Linux and `host.docker.internal` on macOS/Windows).

### Calibration Profiles (`K6_PROFILE`)

All three profiles enforce the **exact same `http_req_failed: ['rate<0.001']` (`>= 99.9%` uptime)** invariant:

| Profile | Webhook Burst | Catalog Storm | Mixed Soak (`healthz` + `readyz` + `catalog` + `lineage` + `webhooks`) |
| :--- | :--- | :--- | :--- |
| `local` | `40 req/s` × `15s` (`p95 < 400ms`) | `30 req/s` × `15s` (`p95 < 150ms`) | `45 req/s` × `30s` (`p95 < 300ms`) |
| `ci` | `250 req/s` × `20s` (`p95 < 250ms`) | `100 req/s` × `20s` (`p95 < 150ms`) | `185 req/s` × `2m` (`p95 < 300ms`) |
| `prod` | `1,000 req/s` × `60s` (`p95 < 250ms`) | `200 req/s` × `60s` (`p95 < 150ms`) | `460 req/s` × `60m` (`p95 < 300ms`) |

```bash
pnpm certify:load
pnpm certify:soak
# Custom profile + scorecard output:
uv run --env-file .env python -m gridtwin.certification.k6_runner --suite all --profile ci \
  --output-json /tmp/k6.json --output-md /tmp/k6.md
```

---

## 2. 7-Category Break-Every-Tool Chaos (`Toxiproxy` + GridTwin)

Opt-in `--profile testing` in `docker/docker-compose.local.yml` starts `ghcr.io/shopify/toxiproxy:2.11.0` with proxies defined in `apps/gridtwin/chaos/toxiproxy/proxies.json` (`postgres_pg16`, `redpanda_kafka`, `rustfs_s3`). Every fault injection uses `try/finally` restoration.

| Check ID | Category | Real Fault Injected & Verified |
| :---: | :--- | :--- |
| `CHAOS-R1` | `R-*` External Systems | Sets GridTwin `cis_sap_isu` to `FAULTED`, probes live `POST /api/v1/connections/{id}/test` (`UNREACHABLE`, zero 500s, `/healthz == 200`), restores `HEALTHY`, verifies recovery |
| `CHAOS-K1` | `K-*/A-*` Kafka & Webhooks | Injects poison-pill + valid webhook; verifies `raw_event_audit` `QUARANTINED` delta `>= 1`, survivor persisted, plus crash-before-offset-commit zero-duplicate recovery |
| `CHAOS-P1` | `P-*` PostgreSQL 16 | Injects `250ms` latency + `reset_peer` via Toxiproxy `:15432`; verifies clean failure & fast pool recovery (`< 500ms`) |
| `CHAOS-S1` | `S-*` S3 / RustFS | Injects `reset_peer` via Toxiproxy `:19000`; verifies fail-closed `Result.fail` and bit-for-bit WORM recovery |
| `CHAOS-T1` | `T-*/E-*` OMS Egress | Sets GridTwin `oms_core` to `DEGRADED`, publishes live outage, verifies zero duplicate deliveries and clean recovery |
| `CHAOS-O1` | `O-*` Idempotency | Fires `10×` simultaneous identical `POST /api/v1/replay/bulk/execute` requests; proves `10/10` `202` and `1` unique `replay_id` |
| `CHAOS-G1` | `G-*` Graceful Drain | Verifies `KafkaMessagePublisher.close()` drains `20/20` in-flight events with `0` leaked threads and `< 2 GB` RSS |

```bash
pnpm infra:up:testing
pnpm certify:chaos
```

---

## 3. Continuous Multi-Day Endurance Watchdog (`pnpm certify:endurance`)

To catch slow memory leaks, DB pool creep, and rolling availability drops over **24 hours to 7+ days**, run the continuous watchdog against a long-lived local or Staging Utility Cell:

```bash
# Quick 2-cycle live smoke check (~20s)
pnpm certify:endurance --max-cycles 2 --interval-seconds 2 --chaos-every-n 0

# 72-hour continuous endurance run (every 5 min, chaos wave every 6th cycle = 30 min)
pnpm certify:endurance \
  --duration-hours 72 \
  --interval-seconds 300 \
  --chaos-every-n 6 \
  --jsonl-log /tmp/integrena-endurance-72h.jsonl \
  --output-json /tmp/integrena-endurance-72h.json \
  --output-md /tmp/integrena-endurance-72h.md
```

**Enforced Endurance SLAs:**
- **`END-01` Rolling Availability:** `>= 99.9%` passing checks across all cycles + `100%` `/readyz` health.
- **`END-02` Memory Stability:** Peak RSS `< 2,048 MB` and late-vs-early RSS drift slope `<= 128 MB`.
- **`END-03` PostgreSQL & Reconciliation Hygiene:** Active PG connections bounded (`<= 100`) and `0` FK orphans across all cycles.
- **Graceful Shutdown:** Handles `SIGINT` / `SIGTERM` cleanly, writing the final JSON/Markdown scorecard before exiting.
