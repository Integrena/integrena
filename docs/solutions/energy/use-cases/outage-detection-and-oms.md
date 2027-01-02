# Use Case 01 — Real-Time Outage Detection & OMS Delivery (`<5s` SLA)

## Goal
Verify that real-time Last-Gasp outage events emitted by a Head-End System (HES) flow end-to-end through Redpanda, the dedicated direct-ingest stream worker (`cell-stream-worker`, zero Temporal RPCs in the hot path), PostgreSQL, and the Outage Management System (OMS) in **under 5 seconds** (target `< 1s` storm detection) with **zero lost events**, **zero duplicate deliveries**, and automatic Kafka offset-hold recovery when OMS is degraded.

---

## How It Works (In Simple Terms)

When smart meters lose power, the utility needs to know **which customer, transformer, and feeder** went down and alert the Outage Management System (OMS) in **under 5 seconds** — even if thousands of meters report at the same time or OMS is temporarily slow.

1. **Meter loses power (Upstream External System):** The HES (e.g., Landis+Gyr) sends a raw "Last-Gasp" outage event to Integrena's event stream (`Redpanda`).
2. **Fast intake (Integrena):** The **Outage Stream Worker** (`StreamDispatchMode.DIRECT_INGEST`) consumes events directly from Kafka in bounded micro-batches (zero per-meter or per-batch Temporal workflow starts, physically isolated from heavy/slow batch jobs).
3. **Enrich with master data (Integrena):** The handler looks up the meter in our synced PostgreSQL tables (`meter_assets`, `grid_topology`, `consumers`) to attach the exact **feeder, transformer, service point, and customer**.
4. **Save & display (Integrena):** Integrena audits the raw stream micro-batch in PostgreSQL (`raw_event_audit`, spilling oversized payloads to RustFS Bronze via Claim-Check), links each record to its `trace_id` (`trace_events` + `trace_record_links`), stores the normalized meter event (`event_category = 'OUTAGE'`) in PostgreSQL (`meter_events`), and records every OMS delivery attempt in the Two-Phase Delivery Ledger (`delivery_ledger`), making both immediately visible under **Integration → Data → Meter Events**, **Lineage**, and **Operations → Deliveries** in the Operations Cockpit.
5. **Reliable delivery (Downstream External System):** Integrena pushes feeder/transformer-grouped alerts to **OMS Core** with a deterministic idempotency key. If OMS is degraded (`503`), the stream worker NACKs the batch (holds the Kafka offset without committing) and retries automatically until delivered — with **zero lost events** and **zero duplicates**. Overdue open outages are escalated selectively by the scheduled **`energy.OutageEscalationSweepWorkflow`** on Temporal's `critical` queue.

---

## Architecture & System Boundaries

```mermaid
flowchart LR
    subgraph UPSTREAM["External Upstream System"]
        HES["HES (Smart Meter Head-End)\nhes_landis_gyr"]
    end

    subgraph INTEGRENA["Integrena Core (Our Platform)"]
        RP["Redpanda Event Stream\nenergy.outages.realtime"]
        STREAM["Direct-Ingest Stream Worker\nRoot-1 InboundStreamBatchAdapter\n+ OutageEscalationActivities\n(0 Temporal RPCs)"]
        MASTER[("PostgreSQL\nMaster Data\nmeter_assets, grid_topology, consumers")]
        CONNDB[("PostgreSQL\nConnections Store\n(active OMS connection)")]
        OUTDB[("PostgreSQL\nraw_event_audit, trace_events, meter_events & delivery_ledger")]
        UI["Operations Cockpit UI\nData (Meter Events) · Lineage · Deliveries"]

        RP --> STREAM
        MASTER -. "1. Enrich meter + feeder" .-> STREAM
        CONNDB -. "2. Resolve OMS URL + auth" .-> STREAM
        STREAM -->|"3. Save outage + trace + ledger"| OUTDB --> UI
    end

    subgraph DOWNSTREAM["External Downstream System"]
        OMS["OMS Core\nPOST /oms/core/oms/v1/outages"]
    end

    HES -->|"Last-Gasp alert"| RP
    STREAM -->|"4. Deliver (idempotent + offset-hold retry)"| OMS
```

---

## Where Data Is Stored

Every step of the outage pipeline persists to an explicit, auditable store:

| Stage | Storage System | Exact Table / Topic | What Is Stored |
| :--- | :--- | :--- | :--- |
| **1. Raw Intake Stream** | **Redpanda (Kafka)** | Topic `energy.outages.realtime` | Raw Last-Gasp JSON events from HES (buffered for bursts, replayed on crash). |
| **2. Malformed / Oversized** | **Redpanda (Kafka)** | Topic `energy.outages.realtime.dlq` | Corrupt or oversized frames rejected without blocking healthy events. |
| **3. Raw Batch Audit** | **PostgreSQL 16 (+ RustFS Bronze)** | **`raw_event_audit`** | Immutable inbound micro-batch audit receipt (`event_type = 'stream:energy.outages.realtime'`, scrubbed summary or `bronze_uri` Claim-Check pointer, status `NORMALIZED`/`QUARANTINED`/`FAILED`). |
| **4. Master Enrichment (Read)** | **PostgreSQL 16** | `meter_assets`, `grid_topology`, `service_points`, `consumers` | Authoritative meter → service point → transformer → feeder → customer lookup. |
| **5. Enriched Meter Events** | **PostgreSQL 16** | **`meter_events`** | Deduplicated, topology-enriched IEC 61968-9 meter events (`id`, `external_event_id`, `event_category = 'OUTAGE'`, `event_type_code`, `meter_serial`, `feeder_id`, `transformer_id`, `severity`, `status`, `detected_at_utc`, `resolved_at_utc`). |
| **6. OMS Delivery Proof** | **PostgreSQL 16** | **`delivery_ledger`** | Two-Phase delivery receipt for every OMS call (`target_system = 'oms'`, `idempotency_key`, `status`, `http_status_code`, `external_ack_id`, request/response JSON). |
| **7. Trace Lineage & Overdue Escalation** | **PostgreSQL + Temporal (`critical`)** | `trace_events`, `trace_record_links`, and `energy.OutageEscalationSweepWorkflow` | `< 2s` trace search linking inbound batch → `meter_events` → OMS `delivery_ledger`; overdue feeder escalations run on Temporal `critical` queue. |

---

## How Customers & Customer Support See Data and Pipeline Details

Everything is accessible through the **Operations Cockpit** sidebar menus and buttons (with role-based access: `Viewer` = read-only, `Operator` = retry/replay, `Admin` = full control):

| What Support Needs to Check | Exact Click Path in the UI | What You See & Can Do |
| :--- | :--- | :--- |
| **See normalized outage data & linked OMS delivery** | Left sidebar → **Integration → Data** → select **Meter Events** → **click any row** | Normalized meter events table (`External Event ID`, `Category`, `Meter Serial`, `HES Vendor`, `Severity`, `Status`, `Feeder`, `Transformer`, local `Detected At`). Clicking any row opens its **Data** tab (fields + clickable Meter/Service Point/Premise/Account/Feeder) and **Pipeline** tab (`oms`, `DELIVERED`, `HTTP 202`, `oms-ack-*`). |
| **Check all outbound deliveries or replay a failed one** | Left sidebar → **Operations → Deliveries** *(filter by `oms`)* | Full delivery ledger across all downstream systems showing `Target (oms)`, `Status`, `HTTP / Attempts`, `Records`, `External ACK`, local `Created` time, and **`Replay`** on failed rows. |
| **Inspect trace lineage & retry errors** | Left sidebar → **Operations → Lineage** (search by `trace_id` or `correlation_id`) or **Integration → Workflows** → **`energy.OutageEscalationSweepWorkflow`** | Complete Inbound → `MeterEvent` → OMS Delivery trace timeline (`execution_engine = STREAM_DIRECT`), plus scheduled overdue SLA escalations on Temporal's `critical` queue. |
| **Check OMS connection health** | Left sidebar → **Integration → Connections** → **Active Connections** tab → click **`Utility OMS Core`** → click **`Test Connection`** | Confirms whether the downstream OMS system is reachable (`HEALTHY 200 OK`) or degraded (`503`). |
| **Check outage escalation alerts** | Click the **Bell icon** (top right) or left sidebar → **Overview → Notifications** | Real-time unread alert badge and inbox for critical outage escalations, with **`Inspect`**, **`Mark Read`**, and **`Acknowledge`** buttons. |

---

## Prerequisites

1. **Core stack and apps are running:**
   - `pnpm infra:up` (Postgres, Temporal, Redpanda, RustFS, SFTPGo, Keycloak)
   - `pnpm dev` (starts API `:8000`, Temporal Worker, **Generic Stream Bridge**, 10 Simulators `:9100`, and Cockpit UI `:5173` automatically — no separate stream terminal needed!)
2. **Master data already synced** (at minimum `meter_assets`, `grid_topology`, `service_points`, `consumers`).

---

## Step 1 — Create the Utility OMS Connection (One-Time Setup)

Integrena resolves its downstream OMS destination dynamically from the active **OMS Connection** in PostgreSQL (zero hardcoded endpoints).

1. In the left sidebar, click **Integration → Connections** (opens on **Connector Directory**).
2. Click **`Connect`** on **`Utility Outage Management System (OMS)`** and fill in:

| UI Field | Exact Value |
| :--- | :--- |
| **Connection Name** | `Utility OMS Core` |
| **Slug** | `oms-core` |
| **Category** | `OMS` |
| **Protocol** | `REST` |
| **Vendor Key** | `utility_oms` |
| **Endpoint URL** | `http://127.0.0.1:9100/oms/core` |
| **Auth Type** | `NONE` *(change from `API_KEY` to `NONE`)* |

3. Click **`Save & Continue`**, then click **`Test Connection`** and confirm **`HEALTHY (200 OK)`**.

---

## Step 2 — Reset Simulator Counters (Clean Baseline)

Start from clean simulator counters so reconciliation counts match only this test run:

```bash
uv run python -m gridtwin.control.cli reset
uv run python -m gridtwin.control.cli status
```

Confirm `oms_core` shows `oms_outages_received: 0` and `hes_landis_gyr` shows `outages_emitted: 0`.

---

## Step 3 — Trigger a Critical Outage Burst

Switch `hes_landis_gyr` to `CRITICAL` load (high-volume Last-Gasp outage burst) and fire one deterministic tick:

```bash
uv run python -m gridtwin.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY
uv run python -m gridtwin.control.cli tick hes_landis_gyr
```

---

## Step 4 — Verify in the Operations Cockpit UI & PostgreSQL

1. **Integration → Data → Meter Events (Data + Pipeline in one place):**
   - In the left sidebar, click **Integration → Data**, and select **Meter Events** from the entity dropdown.
   - Confirm the new outage rows appear with `External Event ID`, `Category` (`OUTAGE`), `Meter Serial`, `HES Vendor`, `Severity`, `Status`, `Feeder`, `Transformer`, and exact local `Detected At` time (`DD MMM YYYY, HH:MM:SS`).
   - **Click any meter event row** to inspect its **Data** tab (record fields + clickable linked Meter/Service Point/Feeder) and **Pipeline** tab (**Outbound Deliveries** showing **`oms`**, **`DELIVERED`**, `HTTP 202`, `oms-ack-*`).
2. **Operations → Deliveries:**
   - In the left sidebar, click **Operations → Deliveries** and filter by `oms`.
   - Confirm **`oms`** deliveries show **`DELIVERED`**, `202 · 1x`, `Records`, and an `oms-ack-*` receipt.
3. **Operations → Lineage:**
   - In the left sidebar, click **Operations → Lineage** and search by the batch `trace_id` or `correlation_id` to inspect the full Inbound → `MeterEvent` → OMS Delivery lineage.
4. **Optional — Direct PostgreSQL Check:**
   ```bash
   docker compose -f docker/docker-compose.local.yml exec -T postgres psql -U integrena -d integrena -c "
   SELECT id, event_category, meter_serial, feeder_id, transformer_id, severity, status, detected_at_utc FROM meter_events ORDER BY detected_at_utc DESC LIMIT 10;
   SELECT id, target_system, status, http_status_code, external_ack_id, record_count, created_at_utc FROM delivery_ledger WHERE target_system = 'oms' ORDER BY created_at_utc DESC LIMIT 10;
   "
   ```

---

## Step 5 — Verify Zero-Loss & `<5s` SLA Reconciliation

Run the simulator reconciliation check:

```bash
uv run python -m gridtwin.control.cli reconcile
```

### Pass Criteria
| Field | Expected |
| :--- | :--- |
| `outages_emitted == oms_outages_received` | Exact match (`> 0`) |
| `zero_duplicates_verified` | `true` |
| `healthy_reconciliation` | `true` |
| `max_detection_latency_ms` | `< 5000` (`< 5s` SLA) |

---

## Step 6 — Test Degraded OMS Recovery (Chaos Test)

Simulate an unstable OMS returning transient `503` errors, then fire another outage burst:

```bash
uv run python -m gridtwin.control.cli set oms_core --health DEGRADED
uv run python -m gridtwin.control.cli tick hes_landis_gyr
```

Wait ~5–10 seconds for Temporal retries to complete, then restore OMS health and reconcile:

```bash
uv run python -m gridtwin.control.cli set oms_core --health HEALTHY
uv run python -m gridtwin.control.cli reconcile
```

### Pass Criteria
- Transient `503` responses cause `OutageEscalationActivities.process_outage_batch` to return `RETRYABLE_ERROR`, which Root-1 `InboundStreamBatchAdapter` maps to `BatchDisposition.nack_all()`, holding the Kafka offset and retrying automatically until OMS recovers.
- Final `oms_outages_received` still equals `outages_emitted`.
- `zero_duplicates_verified: true` (`duplicate_attempts == 0` on OMS Core).

---

## Step 7 — Cleanup

Reset simulator load back to normal when finished:

```bash
uv run python -m gridtwin.control.cli reset
```
