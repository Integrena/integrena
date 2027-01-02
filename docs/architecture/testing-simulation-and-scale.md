# 08 — Testing Strategy, Utility Simulators & 10M-Meter Scale Verification

**Parent Plan:** [master-architecture-plan.md](./master-architecture-plan.md)  
**Methodology:** Strict Red-Green-Refactor (TDD), Zero Mocks for Pure Domain Logic, Real Local Infrastructure for Integration & Chaos Proof

---

## 1. The 7-Layer Enterprise Testing & Certification Pyramid

| Layer | Scope & Tooling | Speed | What It Proves |
| :--- | :--- | :--- | :--- |
| **Layer 1: Pure Domain, Property Fuzzing & Open-Closed Contracts** | `pytest` + `Hypothesis` (`ci` 75 / `nightly` 400 examples in root `conftest.py`) + Open-Closed Connector & Workflow Contract Suites (zero mocks, zero DB) | <5 sec | IEC 61968-9 / OBIS invariants, DST 23h/25h edge cases, 4–7 digit rollovers, HMAC/AES-GCM/SSRF/UTC/JSON security & seedwork invariants, automatic contract compliance for all current & future Connectors and Workflows, and multi-solution coexistence. |
| **Layer 2: Golden-File Parser & OpenAPI Schema Fuzzing** | `pytest` + Polars/PyArrow + `Schemathesis` (`from_asgi("/openapi.json", app)`) | <10 sec | Exact parsing & Quarantine behavior on real Landis+Gyr CMEP, Itron MultiSpeak XML, **ZONOS DLMS/OBIS JSON**, Siemens EnergyIP XML/NDJSON, AND automated OpenAPI contract & Hypothesis query fuzzing proving `0` HTTP 500s and fail-closed `401`/`403`/`503` across all roles. |
| **Layer 3: Temporal Workflow Time-Skipping & Replay Gates** | `WorkflowEnvironment.start_time_skipping()` + `temporalio.worker.Replayer` + `verify_golden_replay_coverage` | <5 sec | Tests **6-hour MDM extract SLA timeouts**, per-HES Child Workflows, out-of-order async signals, live `@workflow.query` progress, AND **NonDeterminism regression checks** against structured JSON golden histories in CI. |
| **Layer 4: Real-Infra Narrow Integration & PG16 `EXPLAIN` Gates** | Real local PostgreSQL 16 (nested `SAVEPOINT` rollbacks + `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` index-scan gates on 5 hot tables) + live Redpanda (`test_kafka_live_contracts.py`) + live RustFS (`test_s3_bronze_live_contracts.py`) | <30 sec | Zero unintended `Seq Scan` regressions on `workflow_executions_index`, `raw_event_audit`, `delivery_ledger`, `webhook_endpoints`, and `trace_events`; single-poller Kafka ACK/DLQ/drain; Bronze WORM SHA-256 & Byte-Range GET; Multi-Tenant RLS isolation; two-phase idempotency. |
| **Layer 5: All-6-Flow Live E2E & Reconciliation (`pnpm certify:flows`)** | `apps/gridtwin/src/gridtwin/certification/` (`--profile smoke\|full`) against live API + Worker + Temporal + Redpanda + PG16 + RustFS + Keycloak + GridTwin | ~15 sec | Automated **Actual vs. SLA** JSON/Markdown scorecard across Security/Negative RBAC Matrix (`SEC-01`) + all 6 data-flow categories (`FLOW-01`..`FLOW-06`: Sync, DATA Webhooks, Commands, Real-Time Outage Stream, Bulk AMI `<2 GB RSS`, Universal Replay & `<2s` Lineage). |
| **Layer 6: Load, 99.9% Uptime Soak & 7-Category Chaos (`pnpm certify:load\|soak\|chaos`)** | `Grafana k6` (`apps/gridtwin/load/k6/`, `local`/`ci`/`prod` profiles, hard `http_req_failed < 0.001` = `>= 99.9%` uptime) + `Toxiproxy` (`--profile testing`) & GridTwin 7-category Break-Every-Tool chaos runner | 1–60 min | Proves sustained `>= 99.9%` availability under webhook bursts, catalog storms, and mixed-traffic soak; proves fail-closed recovery under real TCP latency/reset faults on PG16 & RustFS, GridTwin `FAULTED`/`DEGRADED` external systems, 10x concurrent idempotency storms, and graceful `SIGTERM` drain. |
| **Layer 7: Browser E2E & WCAG 2.1 AA Accessibility (`pnpm certify:web`)** | `Playwright` (Chromium) + `@axe-core/playwright` (`core/services/web/e2e/`) | ~30 sec | Real Keycloak OIDC login flows, 4-Layer RBAC UI guardrails (`viewer` vs `admin`), live Cockpit routes (`/`, `/connections`, `/workflows`, `/lineage` `<2s`, `/quarantine`, `/notifications`), `0` console/5xx errors, and `0` critical/serious WCAG 2.1 AA violations. |

---

## 2. Mandatory Energy Edge-Case Test Matrix (Non-Negotiable)

Every core release (`integrena`) MUST pass these exact automated test cases:

1. **DST Spring Forward (23-Hour Day):** `America/Chicago` second Sunday of March — validates 92 valid 15-min intervals (not 96) and quarantines impossible `02:15` local timestamps as `INVALID_TIMESTAMP`.
2. **DST Fall Back (25-Hour Day):** `America/Chicago` first Sunday of November — validates 100 valid 15-min intervals with distinct UTC timestamps (`01:00-05:00` vs `01:00-06:00`), and quarantines offset-less ambiguous timestamps as `AMBIGUOUS_DST_MISSING_OFFSET`.
3. **Register Rollover:** Cumulative 5-digit dial wrapping `99995.0 → 00010.5` produces `+15.5 kWh` tagged `REGISTER_ROLLOVER_ADJUSTED`.
4. **Solar Net-Metering vs. Standard Negative Fraud:** Negative values accepted and channel-split on `is_solar_bidirectional=True`; quarantined (`NEGATIVE_CONSUMPTION_VALUE`) on standard meters.
5. **Quarantine-and-Continue Reconciliation:** 1,000,000-row batch with 250 intentionally corrupted rows (bad XML, unknown meter, negative reading) delivers **999,750 valid rows** to Silver & MDM and writes **250 rows** to `quarantine.parquet` with exact `raw == valid + quarantined + duplicate` proof.
6. **Two-Phase Delivery Idempotency:** Re-running a completed SAP IS-U / MDM delivery activity 3 times makes **exactly 1** HTTP/Kafka call and returns the cached `external_ack_id` on retries 2 and 3.
7. **HTTP 429 `Retry-After` Compliance:** Mock SAP IS-U returns `429 Retry-After: 45` → verifies Temporal reschedules with exact 45-second delay without marking the job failed.
8. **ZONOS DLMS/OBIS Billing Profile & Dual-Timestamp Fidelity:** Parses `ZONOS_sample_DBReadfor_Profiles.json` verifying TOU tariff tiers `1-0:1.8.0*255`..`1.8.8*255`, `kVAh` (`1-0:9.8.0*255`), Max Demand `kW`/`kVA` preserving distinct `capturedAt` (`2026-10-31`) vs `measuredAt` (`2026-10-07`), `statusWord`, and `revision` superseding (`revision=1` overwrites `revision=0` in Iceberg/ClickHouse).
9. **SCD Type-2 Meter Swap Backfill Accuracy:** Meter A swapped for Meter B at `service_point_id=SP-100` on Oct 15; backfilling Oct 1–30 assigns Oct 1–14 readings to Meter A's historical multiplier and Oct 15–30 to Meter B accurately.
10. **Outage-Burst Micro-Batch & Feeder Escalation Sweep:** Injects 500,000 Last-Gasp events over 120 seconds across 100 feeders; verifies <1s OMS alert P99 (zero Temporal start surge), feeder-grouped escalation after 4 hours, and clean cancellation when `OutageRestored` arrives before sweep.
11. **Temporal Replay Non-Determinism Gate:** Replays archived production `MdmHesExtractWorkflow` JSON histories through `temporalio.worker.Replayer` on every PR so in-flight workflows can never break on deploy.
12. **Helm & Provider Infrastructure Contract Tests (`infra`):** Automated `helm unittest`, `kubeconform`, Trivy K8s checks, and provider IaC contract tests assert zero public DB/object buckets, WORM Object Lock enabled on Bronze (S3/MinIO), KMS/Vault encryption at rest, K8s `NetworkPolicy` bulkhead enforcement, and zero cloud SDK imports inside application packages.

---

## 3. Built-In Utility Simulator Suite (`apps/gridtwin/`)

Included inside `integrena` so engineers and CI never depend on live utility networks:

* **Landis+Gyr Simulator:** REST extract endpoint + deterministic CMEP CSV generator (configurable row counts, error injection, 429 throttling, async SFTP drop delay).
* **Itron MultiSpeak SOAP Simulator:** SOAP 1.2 + WS-Security endpoint + streaming MultiSpeak XML generator (supports 2 GB file generation with DST/rollover/corrupt-row injection).
* **Siemens EnergyIP Simulator:** REST/XML command receiver + NDJSON interval emitter.
* **Oracle MDM & SAP IS-U Simulators:** Consumes Kafka + S3 claim-check + SOAP/REST billing upserts, verifies zero duplicates, and injects configurable `429`/`503` brownouts.
* **Outage-Burst Generator (`outage_burst_bench`):** Fires **500,000 synthetic "Last Gasp" outage events over 120 seconds** onto `energy.outages.realtime` while `ami-bulk-worker` simultaneously ingests 50M historical interval readings — certifying bulkhead isolation before every major release.

---

## 4. Mandatory CI Quality Gates (Every PR)

### Python (`integrena` & `utility-<customer>`)
1. `uv run ruff check .` & `uv run ruff format --check .` (zero warnings, zero file-level `# ruff: noqa`)
2. `uv run mypy core connectors solutions apps scripts migrations` (`--strict`, zero `# type: ignore`, zero `typing.Any`)
3. `uv run tach check` (strict 3-root Option A DAG + AST cross-package DAG, pure-domain, cloud-agnostic, and no-logging guards)
4. `semgrep --config=.semgrep/integrena-rules.yml --error core connectors solutions apps scripts migrations` (enterprise static security & architecture analysis)
5. `pytest -W error::ResourceWarning` Pyramid Markers (`unit`, `narrow_integration`, `integration`, `e2e`) with **Enforced Per-Package Coverage Thresholds (`scripts/check_coverage.py`)**:
   * **Pure Business Logic (`core/platform/seedwork`, `core/platform/authz/domain`, `solutions/energy/domain/models`, `apps/gridtwin/src/gridtwin/domain`):** **≥ 90%**
   * **All Other Core & App Packages (`core/platform/*`, `solutions/energy/*`, `core/services/{api,worker}`, `apps/gridtwin`):** **≥ 80%**
   * **Utility Customer Repos (`utility-<customer>`):** **≥ 85%**
6. **OCI Docker Build + Trivy CRITICAL CVE Scan** (`Dockerfile.runtime`, `Dockerfile.api`, `utility-<customer>/Dockerfile`) + **Trivy K8s Misconfiguration Scan** (`infra`).

### TypeScript (`core/services/web` & `core/ui`)
1. `pnpm run typecheck:web` (`tsc --noEmit`)
2. `pnpm run lint:web` (`oxlint`)
3. `pnpm run test:web` (`vitest run`)
4. `pnpm run build:web`

### Live Cell & Release Certification Guides (SRP Operational Docs)
See [Testing & Certification Guides Index](../guides/testing/README.md) for dedicated SRP playbooks:
1. [Unit, Property & Contract Testing](../guides/testing/unit-property-and-contracts.md) — `Hypothesis`, `Schemathesis`, Open-Closed Connector/Workflow contracts & Temporal Replay Gate
2. [Live Flows & Infrastructure Certification](../guides/testing/live-flows-and-infra-certification.md) — `pnpm certify:infra`, `certify:smoke`, `certify:flows`, and `certify:exhaustive` (**21/21** workflows & pipelines live)
3. [Load, Chaos & Multi-Day Endurance](../guides/testing/load-chaos-and-endurance.md) — `pnpm certify:load`, `certify:soak` (`99.9%` uptime), `certify:chaos` (`Toxiproxy` + GridTwin), and `certify:endurance` (24h–7d+ continuous watchdog)
4. [Browser E2E & Accessibility](../guides/testing/browser-e2e-and-accessibility.md) — `pnpm certify:web` (`Playwright` + `@axe-core/playwright` WCAG 2.1 AA)
5. [CI, Nightly & Release Gates](../guides/testing/ci-and-release-gates.md) — `ci.yml`, `e2e-certification.yml`, `release-certification.yml`, and `security-audit.yml` (`pip-audit` + Trivy)
