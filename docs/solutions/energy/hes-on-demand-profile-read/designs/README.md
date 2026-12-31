# HES On-Demand Profile Read — Standalone Design & Flow Documents

Each file below is a self-contained technical design and execution flow document for **one** profile and **one** command destination (`Meter` or `HESDB`), matching the eight functional specifications in [../use-cases/](../use-cases/billing-profile-hesdb.md).

## Connected Async Execution Model (All 8 Use Cases × 3 Transport Topologies)

All 8 profile-read use cases operate as **2-step Connected Async Workflows** backed by Root-1 `platform_workflow_links` (`24` operational workflows grouped into `8` collapsible catalog folders — 8 Step-1 Temporal + 8 Step-2 Webhook Temporal + 8 Step-2 Kafka `DIRECT_INGEST` — plus `1` system `ProfileReadExpirySweepWorkflow` = `25` catalog entries total):

1. **Step 1 — Send Command to HES (`*ProfileReadWorkflow` · Temporal):** Accepts the durable MDMS batch (`POST /api/v1/cmd/bulk/profile/async`), dispatches the profile read to the vendor HES, archives raw bytes to Bronze WORM, and on HTTP `202` Sync ACK registers a `WAITING` link in `platform_workflow_links` keyed by `{vendor}:{hes_job_id}`.
2. **Step 2 — Receive Data from HES (Transport-Decoupled; Shared OBIS Transform `_callback_transform.py`):**
   - **Scenario 1 — MDM owns Kafka (`*ProfileKafkaStream` · `DIRECT_INGEST`):** HES publishes async callbacks to **Integrena Kafka** (`hes.profile.callbacks`) → `cell-stream-worker` consumes in triple-capped micro-batches (`2,000` msgs / `4 MiB` / `100 ms`), bulk-correlates `platform_workflow_links` in 1 CTE, normalizes OBIS registers, publishes pipelined JSON batches to **MDM external Kafka**, writes `< 2 ms` Audit Tap frames to `integrena.audit.payloads`, and bulk-upserts `workflow_executions_index` (`task_queue="stream-direct"`). Zero Temporal workflows and zero RustFS writes on the hot path.
   - **Scenario 2 — HES owns Kafka (`*ProfileKafkaStream` · `DIRECT_INGEST`):** Identical handler code configured via `--connection <hes_kafka_connection>` to consume from **HES external Kafka** and publish to **Integrena Kafka** for MDM consumption.
   - **Scenario 3 — HTTP Webhook (`*ProfileResponseWorkflow` · Temporal):** HES pushes HMAC-verified HTTP webhooks → `cell-api` → Temporal response workflow → OBIS transform → Destination Kafka via Two-Phase Delivery Ledger.
3. **Background Audit Archiver (`platform_stream_audit_archiver` · `DIRECT_INGEST`):** Independently consumes `integrena.audit.payloads` in `5,000`-msg / `32 MiB` / `1s` batches, writes per-record `zlib`-compressed `.igb` bundles to RustFS (1 object per 5,000 records), and bulk-backfills `bronze_uri` / `outbound_payload_uri` byte-range pointers on `raw_event_audit` and `delivery_ledger`.
4. **Customer Support Observability (`< 2s`) & 1-Click Surgical Replay:** Support searches by `deviceId`, `requestId`, or `vendor:hesJobId`; inspects untouched Inbound + Outbound bytes live on Day 0 (`HOT_KAFKA_SEEK`) or Day 60+ (`COLD_OBJECT_RANGE` O(1) HTTP Range read with SHA-256 verification and decompression-bomb guards); inspects quarantined poison frames with explicit `remediation_hint`; and triggers 1-click surgical replay (`POST /api/v1/replay/execute`) appending an immutable `WorkflowLinkKind.REPLAY` edge under Step 1.
5. **Expiry Sweep (`ProfileReadExpirySweepWorkflow`):** Periodically claims overdue `WAITING` links and reconciles overdue `AWAITING_HES_DATA` commands, publishing terminal `EXPIRED` outcomes to MDM Kafka.

## Eight Design & Flow Documents

| Profile | Source | Profile OBIS | Kafka Topic | Date Window | Design & Flow Document |
|---|---|---|---|---|---|
| Instant Read | `Meter` | `1.0.94.91.0.255` | `INSTANTANEOUS_PROFILE` | **Omitted** | [instant-read-meter.md](instant-read-meter.md) |
| Instant Read | `HESDB` | `1.0.94.91.0.255` | `INSTANTANEOUS_PROFILE` | **Required** `[startDate, endDate)` | [instant-read-hesdb.md](instant-read-hesdb.md) |
| Daily Load Profile | `Meter` | `1.0.99.2.0.255` | `DAILY_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [daily-load-profile-meter.md](daily-load-profile-meter.md) |
| Daily Load Profile | `HESDB` | `1.0.99.2.0.255` | `DAILY_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [daily-load-profile-hesdb.md](daily-load-profile-hesdb.md) |
| Delta Load Profile | `Meter` | `1.0.99.1.0.255` | `DELTA_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [delta-load-profile-meter.md](delta-load-profile-meter.md) |
| Delta Load Profile | `HESDB` | `1.0.99.1.0.255` | `DELTA_LOAD_PROFILE` | **Required** `[startDate, endDate)` | [delta-load-profile-hesdb.md](delta-load-profile-hesdb.md) |
| Billing Profile | `Meter` | `1.0.98.1.0.255` | `BILLING_PROFILE` | **Required** `[startDate, endDate)` | [billing-profile-meter.md](billing-profile-meter.md) |
| Billing Profile | `HESDB` | `1.0.98.1.0.255` | `BILLING_PROFILE` | **Required** `[startDate, endDate)` | [billing-profile-hesdb.md](billing-profile-hesdb.md) |

## Shared Energy Master-Data Design
- [OBIS Code Catalog](../../obis-code-catalog.md) — 3-tier DB-backed `obis_code_definitions` master-data table, plain-English operator descriptions, Admin CRUD/import APIs, and TTL-cached runtime lookup.
