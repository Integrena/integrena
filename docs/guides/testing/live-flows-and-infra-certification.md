# Live Flows & Real-Infrastructure Certification (Layers 4–5)

**Parent Index:** [Testing & Certification Guides](./README.md)

This guide covers verification against **real running infrastructure** (PostgreSQL 16, Temporal, Redpanda/Kafka, RustFS/S3, Keycloak, GridTwin, API, and Workers).

---

## 1. Real Infrastructure Contracts (`pnpm certify:infra`)

Validates Layer-1 infrastructure adapters against live services (gated behind `INTEGRENA_LIVE_INFRA_TESTS=1` for Kafka/S3 so PG-only PR CI stays fast):

| Suite | File | Proves |
| :--- | :--- | :--- |
| **PG16 `EXPLAIN` Gates** | `core/platform/database/tests/integration/test_explain_plan_gates_pg.py` | Zero accidental `Seq Scan` regressions across all 5 hot Layer-1 tables (`workflow_executions_index`, `raw_event_audit`, `delivery_ledger`, `webhook_endpoints`, `trace_events`) |
| **Live Kafka / Redpanda** | `core/platform/pubsub/tests/integration/test_kafka_live_contracts.py` | Single-poller 40-msg concurrent burst, zero thread leak on `close()`, real consumer ACK, and poison-pill `REJECT` → `.dlq` routing |
| **Live RustFS / S3 Bronze** | `core/platform/storage/tests/integration/test_s3_bronze_live_contracts.py` | Bronze WORM `put_partitioned`, bit-for-bit SHA-256 roundtrip, Byte-Range GET for `<2s` support inspection, fail-closed missing-key `Result.fail` |

```bash
pnpm certify:infra
```

---

## 2. Live Workflow & Data-Flow Certification Profiles

All profiles run via `apps/gridtwin/src/gridtwin/certification/cli.py` and emit a unified **Actual vs. SLA** Markdown + JSON scorecard (`--output-json`, `--output-md`):

| Profile | Command | Wall Time | Coverage |
| :--- | :--- | :---: | :--- |
| **Smoke** | `pnpm certify:smoke` | `~8s` | Security/RBAC Negative Matrix (`SEC-01`) + representative live checks across Flows #1–#4 & #6 |
| **Full** | `pnpm certify:flows` | `~12s` | Everything in Smoke + higher webhook batch (`40`) + Flow #5 Bulk AMI & Outage Storm bulkhead (`< 2 GB RSS`, crash-recovery proof) |
| **Exhaustive (21/21)** | `pnpm certify:exhaustive` | `~25s` | Everything in Full **plus** live execution of **all 19 Temporal workflows** (all 8 `ProfileRead` variants, both `Notification` workflows, `OutageEscalationSweep`, `MdmHesExtract` + `HesVendorExtractChild`, `RemoteDisconnectBatch`, `MeterAssetSync`, `ServiceOrderSync`, `WorkOrderSync`, `ConnectionEntitySync`, `Replay`) + both real-time Kafka pipelines |

### Saving Machine-Readable Scorecards

```bash
uv run --env-file .env python -m gridtwin.certification.cli \
  --profile exhaustive \
  --output-json /tmp/exhaustive-scorecard.json \
  --output-md /tmp/exhaustive-scorecard.md
```

---

## 3. Complete 21 / 21 Workflow & Pipeline Coverage Matrix

| Group | Workflows / Pipelines | Trigger Used in `exhaustive` |
| :--- | :--- | :--- |
| **Security & RBAC** | Perimeter `401`/`403`/`422`, bad HMAC, inverted replay window | Live HTTP across `viewer`, `operator`, `admin` JWTs |
| **Real-Time Streams (2)** | `integrena.webhooks.data.ingress`, `energy.outages.realtime` | Signed HMAC HTTP ingress + Redpanda Kafka publish → PG & OMS reconciliation |
| **Profile Read Suite (8)** | `Instantaneous`, `DailyLoad`, `DeltaLoad`, `Billing` × `HESDB` & `METER` | `POST /api/v1/cmd/bulk/profile/async` (`8/8` `202 Accepted`) |
| **Platform Notifications (2)** | `NotificationDispatchWorkflow`, `CriticalNotificationDispatchWorkflow` | `POST /api/v1/notifications/test` (`INFO` + `CRITICAL`, `2/2` `202`) |
| **Core Energy Orchestration (9)** | `ConnectionEntitySync`, `Replay`, `OutageEscalationSweep`, `MdmHesExtract`, `HesVendorExtractChild`, `RemoteDisconnectBatch`, `MeterAssetSync`, `ServiceOrderSync`, `WorkOrderSync` | Live Connections Sync API, Replay API, and Temporal gRPC worker execution |
