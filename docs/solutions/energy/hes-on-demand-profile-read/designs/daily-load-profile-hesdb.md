# Design & Flow — Daily Load Profile (HESDB Read)

> **Use Case:** `DAILY_LOAD_PROFILE` — `HESDB`  
> **Profile OBIS:** `1.0.99.2.0.255`  
> **Inbound API:** `POST /api/v1/cmd/bulk/profile/async` (`PlatformCapability.OPS_OPERATOR`)  
> **Destination Kafka Topic:** `DAILY_LOAD_PROFILE` (message key: `deviceId`, encoding: UTF-8 JSON array)  
> **Functional Specification:** [use-cases/daily-load-profile-hesdb.md](../use-cases/daily-load-profile-hesdb.md)  
> **Shared Master-Data Catalog:** [OBIS Code Catalog](../../obis-code-catalog.md)  
> **Vendor Reference Schema:** [db-read-profile-schema.txt](../../vendors/zonos/db-read-profile-schema.txt)

---

## 1. Scope & Architectural Principles

This document is the standalone technical design and execution flow for **Daily Load Profile — HESDB Read**. Each `profileData` item represents one midnight daily cumulative capture stored in HESDB within the requested `[startDate, endDate)` window.

### Non-Negotiable Invariants
1. **HESDB-Only Execution:** This use case targets `commandTo = "HESDB"` exclusively. It retrieves stored daily captures from the Head-End System database without contacting the physical meter and **never** falls back to a live meter read.
2. **Data Placement Boundary (Control State vs. Profile Payload — Platform-Wide Rule):**
   - **PostgreSQL 16 stores control-plane & command-tracking state ONLY** (`profile_read_batches`, `profile_read_commands`, `raw_event_audit`, `delivery_ledger`, and master data). **Zero** daily load profile reading rows are ever persisted in PostgreSQL, regardless of data volume.
   - **Object Storage (RustFS / S3 Bronze WORM)** stores the immutable raw HESDB JSON payload (`sha256`-verified, referenced by `bronze_uri` from PostgreSQL) for audit and replay.
   - **Destination Kafka (`DAILY_LOAD_PROFILE`)** carries the mapped MDMS JSON array downstream.
3. **Store-Before-Forward & Crash-Safe Dispatch:** Control-plane rows (with deterministic `temporal_workflow_id = "profile-read:{batch_id}"`) commit durably to PostgreSQL **before** returning `202 Accepted` or starting Temporal. On identical-fingerprint replay while `status == RECEIVED`, `start_command_workflow` is still invoked (`WorkflowAlreadyStarted` treated as `Ok`) to prevent orphaned batches after a transient `503`.
4. **First-Class Errors (`Result[T, DomainError]`):** Domain rules, connectors, mappers, repositories, use cases, and activities return typed `Result[T, DomainError]` values using `core/platform/seedwork` error subclasses — **never** raising exceptions for expected failures.
5. **Zero External I/O Inside DB Transactions:** DB sessions close strictly before HESDB HTTP calls, Bronze object writes, or Kafka publishes.
6. **3-Root Option A Isolation:** Zero changes to `core/platform/*`; pure read-only ZONOS client in `connectors/apps/zonos/entities/profiles.py` (zero `delivery_ledger`); pure domain/mappers/data/use_cases inside `solutions/energy/` using an OCP `HesProfileReaderPort` registry and `connections.ports.JsonMessagePublisherPort`.
7. **Terminal Guarantee:** Every requested `devices[]` item (`deviceId` + `trackingId`) produces a terminal UTF-8 JSON array message on `DAILY_LOAD_PROFILE` (including `NO_DATA`, `FAILED`, and `EXPIRED` with `profileData: []` and structured `error`).

---

## 2. End-to-End Architecture & Data Flow

```mermaid
flowchart LR
    Caller["MDMS / SOA Caller"] -->|"POST /api/v1/cmd/bulk/profile/async"| Route["energy.use_cases.profile_read.routes<br/>(Raw JSON -> MDMS 400/202 Envelope)"]
    Route -->|"AuthZ (OIDC + Local PDP: OPS_OPERATOR)"| AuthZ["core/platform/authz"]
    Route -->|"1. Validate & Atomic Persist (before 202)"| PG[("PostgreSQL 16<br/>raw_event_audit,<br/>profile_read_batches,<br/>profile_read_commands")]
    Route -->|"2. Start Workflow (batch_id < 500 B)"| WF["DailyLoadHesdbProfileReadWorkflow<br/>(Temporal @workflow.defn, DEFAULT)"]

    WF -->|"3. Load keyset chunk (250 devices)<br/>@activity_tier(DEFAULT)"| ActLoad["load_due_chunk"]
    ActLoad -->|"4. Single batch lookup (IN clause)"| Master[("Master Data & Config<br/>meter_assets, meter_hes_bindings,<br/>obis_code_definitions, connections, policies")]

    WF -->|"5. Per-vendor egress bulkhead<br/>@activity_tier(EGRESS) -> egress.<vendor>"| ActExec["execute_hesdb_chunk"]
    ActExec -->|"6. HesProfileReaderPort registry"| ZonosConn["connectors.apps.zonos.entities.profiles<br/>(fetch_hesdb_profile, read-only)"]
    ZonosConn -->|"7. POST /api/dbread/profiles/read"| HESDB["ZONOS HESDB"]
    HESDB -->|"8. Raw JSON bytes (sha256)"| Bronze[("Bronze WORM Storage<br/>(RustFS / S3 via obstore)")]
    HESDB -->|"9. Pure ZONOS -> Canonical -> MDMS JSON"| Mappers["mappers.zonos.profile_mapper +<br/>mappers.mdms_profile_kafka.serializer"]
    Mappers -->|"10. Two-Phase Delivery Ledger"| Ledger["DeliveryExecutorPort +<br/>JsonMessagePublisherPort (connections)"]
    Ledger -->|"11. Publish raw [...] bytes (key=deviceId)"| Kafka["Destination Kafka<br/>Topic: DAILY_LOAD_PROFILE<br/>(+ optional PROFILE_COMMAND_STATUS)"]
    ActExec -->|"12. Update attempt / terminal state"| PG
    PG -.->|"Declarative EntityTableSpec<br/>(connection_scoped=False)"| Cockpit["Operations Cockpit Data Explorer<br/>(Layer-1 PlatformEntityCatalogService)"]
```

### Destination Kafka Resolution & Audit Contract
- **Connection Lookup:** Resolved dynamically from `connections` where `category in (EnergyConnectionCategory.MDM, PlatformConnectionCategory.MESSAGING)` (or pinned via `policy.destination_kafka_connection_slug`) **and** `protocol == ConnectionProtocol.KAFKA`, failing closed on 0 or `> 1` matches.
- **JSON-Array Ledger Audit:** `DeliveryExecutionRequest.payload_bytes` holds the exact UTF-8 JSON array `[ { ... } ]` published via `JsonMessagePublisherPort.publish_json`, while `request_payload_json` holds a scrubbed `JsonDict` wrapper `{"topic": "DAILY_LOAD_PROFILE", "key": device_id, "items": [...]}` (or spills above `100 KiB`).

---

## 3. Detailed Execution Sequences

### 3.1 Synchronous Request Acceptance, Validation & Idempotency

```mermaid
sequenceDiagram
    autonumber
    participant Caller as MDMS / SOA Caller
    participant Route as profile_read/routes.py
    participant PDP as Layer-1 AuthZ PDP
    participant UC as SubmitBulkProfileReadUseCase
    participant PG as PostgreSQL 16
    participant Temporal as IngressTemporalDispatcher

    Caller->>Route: POST /api/v1/cmd/bulk/profile/async
    Route->>PDP: Verify JWT + PlatformCapability.OPS_OPERATOR (fail-closed 401/403/503)
    PDP-->>Route: AuthenticatedOperator
    Route->>Route: Parse raw JSON body (avoid FastAPI 422; malformed JSON -> ValidationError)
    Route->>UC: execute(SubmitBulkProfileReadCommand)
    UC->>UC: Validate envelope & (DAILY_LOAD_PROFILE, HESDB) catalog rules
    Note over UC: profileType=PROFILES, profileName=DAILY_LOAD_PROFILE, commandTo=HESDB,<br/>startDate & endDate REQUIRED (startDate < endDate),<br/>retryCount non-negative integer string or omitted, unique trackingIds, <= max_bulk_devices
    alt Validation fails
        UC-->>Route: Result.fail(ValidationError)
        Route-->>Caller: 400 Bad Request {requestId, result:false, data:[], message, error:{code, description}, timestamp}
    end
    alt Bulk size exceeds policy cap
        UC-->>Route: Result.fail(PayloadTooLargeError)
        Route-->>Caller: 413 Payload Too Large {requestId, result:false, data:[], error:{code:BULK_LIMIT_EXCEEDED, description}, timestamp}
    end
    UC->>UC: Compute canonical request_fingerprint_sha256
    UC->>PG: BEGIN TX: lookup UNIQUE(source_system, request_id)
    alt Identical fingerprint replay
        PG-->>UC: Existing batch row (status, temporal_workflow_id, ack_timestamp_utc)
        opt batch.status == RECEIVED (guards against prior Temporal 503)
            UC->>Temporal: start_command_workflow(workflow_id=batch.temporal_workflow_id)
            Temporal-->>UC: Started / AlreadyStarted (idempotent Ok)
        end
        UC-->>Route: Original 202 ack (zero duplicate execution)
        Route-->>Caller: 202 Accepted
    else Conflicting fingerprint
        PG-->>UC: Mismatch
        UC-->>Route: Result.fail(ConflictError)
        Route-->>Caller: 409 Conflict (MDMS error envelope)
    else New request_id
        UC->>PG: INSERT raw_event_audit + profile_read_batches (temporal_workflow_id=profile-read:{batch_id}) + profile_read_commands (1,000-row chunks)
        UC->>PG: COMMIT (durable acceptance BEFORE 202)
        UC->>Temporal: start_command_workflow(workflow_id=profile-read:{batch_id}, payload={batch_id, policy_key})
        Temporal-->>UC: Started / AlreadyStarted
        UC-->>Route: AcceptedAckDto
        Route-->>Caller: 202 Accepted {profileName:["DAILY_LOAD_PROFILE"], commandTriggered:"Bulk"}
    end
```

### 3.2 Asynchronous HESDB Daily Load Read, Mapping, Retry, Expiry & Kafka Delivery

```mermaid
sequenceDiagram
    autonumber
    participant WF as DailyLoadHesdbProfileReadWorkflow
    participant Load as load_due_chunk [DEFAULT]
    participant Exec as execute_hesdb_chunk [EGRESS]
    participant PG as PostgreSQL 16
    participant Zonos as HesProfileReaderPort (zonos)
    participant Bronze as RustFS / S3
    participant Kafka as Kafka (DAILY_LOAD_PROFILE)

    loop While unfinished commands remain (continue_as_new every 200 rounds)
        WF->>Load: load_due_chunk(batch_id, now_utc, limit=250)
        Load->>PG: 1) Reclaim stale DISPATCHING leases<br/>2) Mark expired commands EXPIRED<br/>3) Keyset SELECT & claim due commands (set lease)<br/>4) Batch lookup meter_assets + meter_hes_bindings + connections
        Load-->>WF: expired_ids + vendor_grouped_chunks + next_wake_utc

        opt Expired commands exist
            WF->>Exec: publish_expired_outcomes [DEFAULT](batch_id, expired_ids)
            Exec->>Kafka: Two-Phase DeliveryLedger -> publish raw [...] (responseFrom=HESDB, profileData=[], error.code=COMMAND_EXPIRED or DATA_NOT_AVAILABLE)
            Exec->>PG: Persist delivery_ledger_id + completed_at_utc
        end

        loop For each vendor chunk (task_queue = egress.<vendor>)
            WF->>Exec: execute_hesdb_chunk(batch_id, vendor, command_ids)
            alt deviceId missing in master data
                Exec->>Kafka: Publish terminal FAILED (error.code=DEVICE_NOT_FOUND, profileData=[])
                Exec->>PG: Mark command FAILED
            else Meter binding resolved
                Exec->>Zonos: fetch_hesdb_profile(hes_device_id, profile_obis=1-0:99.2.0*255, start_utc, end_utc, timeout=min(attempt_timeout, remaining_to_expiry))
                alt ZONOS returns HTTP 200 JSON
                    Exec->>Bronze: Put raw JSON bytes (bronze/profile_read/zonos/{batch_id}/{tracking_id}_a{n}.json + sha256)
                    Exec->>Exec: Map ZONOS JSON -> CanonicalDailyCaptures -> MDMS JSON array (dotted OBIS, local TZ, [startDate, endDate))
                    alt Hard deadline expired before publish
                        Exec->>Kafka: Suppress stale payload; publish EXPIRED (profileData=[])
                        Exec->>PG: Mark command EXPIRED
                    else Valid before deadline
                        Exec->>Kafka: Two-Phase DeliveryLedger -> publish_json(topic=DAILY_LOAD_PROFILE, key=deviceId, payload_bytes=[...])
                        opt policy.publish_status_topic == True
                            Exec->>Kafka: Publish completion summary to PROFILE_COMMAND_STATUS (key=deviceId)
                        end
                        Exec->>PG: Mark command terminal (SUCCESS / PARTIAL_SUCCESS / NO_DATA) + bronze_uri + delivery_ledger_id
                    end
                else Non-retryable error OR retry_count exhausted
                    Exec->>Kafka: Publish terminal FAILED (responseFrom=HESDB, profileData=[], error={code, message})
                    Exec->>PG: Mark command FAILED + error_code
                else Retryable error AND retries/expiry remain
                    Exec->>PG: attempts_used += 1, status=RETRY_SCHEDULED, next_attempt_at_utc = now + retry_interval, dispatch_lease_expires_at_utc = NULL
                end
            end
        end

        opt next_wake_utc is not None
            WF->>WF: await workflow.sleep(next_wake_utc - workflow.now())
        end
    end

    WF->>PG: finalize_batch [DEFAULT](batch_id) -> COMPLETED / PARTIAL / FAILED / EXPIRED
```

---

## 4. Device Command State Machine & First-Class Error Model

### 4.1 Per-Device State Machine (With Crash-Recovery Lease)

```mermaid
stateDiagram-v2
    [*] --> PENDING : Batch committed (202 Accepted)
    PENDING --> EXPIRED : expiryTimestamp elapsed before first attempt
    PENDING --> DISPATCHING : Claimed in due chunk (lease set)
    DISPATCHING --> RETRY_SCHEDULED : Worker crash / dispatch_lease_expires_at_utc elapsed (reclaimed safely; delivery_ledger deduplicates)
    DISPATCHING --> SUCCESS : All requested daily captures retrieved and published
    DISPATCHING --> PARTIAL_SUCCESS : Subset of daily dates retrieved and published
    DISPATCHING --> NO_DATA : HESDB returned 0 daily captures in window and published
    DISPATCHING --> RETRY_SCHEDULED : Retryable error and retries or expiry remain
    DISPATCHING --> FAILED : Non-retryable error or retryCount exhausted
    DISPATCHING --> EXPIRED : Hard deadline reached during or before publish
    RETRY_SCHEDULED --> DISPATCHING : next_attempt_at_utc reached (lease set)
    RETRY_SCHEDULED --> EXPIRED : expiryTimestamp reached before next retry
    SUCCESS --> [*]
    PARTIAL_SUCCESS --> [*]
    NO_DATA --> [*]
    FAILED --> [*]
    EXPIRED --> [*]
```

### 4.2 Retry & Expiry Decision Matrix (`domain/rules/profile_read_rules.py`)

| `retryCount` | `expiryTimestamp` | Execution Behavior |
|---|---|---|
| `"5"` supplied | Supplied | 1 initial attempt + up to 5 retries spaced by `retryInterval` (default `15 mins`). Stop at count exhaustion (`FAILED`) or deadline (`EXPIRED`), whichever occurs first. |
| `"5"` supplied | Omitted | 1 initial attempt + up to 5 retries; no request-level expiry (bounded by policy safety ceiling). |
| Omitted | Supplied | **Time-based retries** spaced by `retryInterval` until `expiryTimestamp` (never default to `0`). |
| Omitted | Omitted | Effective `retryCount = 0` — initial attempt only. |
| `"0"` supplied | Either | Initial attempt only; supplied deadline still applies. |

### 4.3 First-Class Error Model (`Result[T, DomainError]`)

`profile_read/routes.py` parses raw JSON and serializes `Result.err` into the MDMS wire envelope (`400` for `ValidationError`), leaving global `http_api/errors.py` `422` semantics unchanged for Cockpit routes.

#### Synchronous Ingestion Errors (`ProfileReadValidationErrorCode(StrEnum)`)

| Failure Condition | Typed Error Code | `seedwork` Error Class | `retryable` | HTTP Status |
|---|---|---|---|---:|
| Malformed JSON or unsupported `profileName` / `profileType` / `commandTo` | `INVALID_REQUEST_BODY`, `INVALID_PROFILE_NAME`, `INVALID_PROFILE_TYPE`, `INVALID_COMMAND_DESTINATION` | `ValidationError` | `False` | `400` |
| Missing or inverted `[startDate, endDate)` or bad timestamp | `INVALID_DATE_RANGE`, `INVALID_TIMESTAMP_FORMAT` | `ValidationError` | `False` | `400` |
| Invalid `retryCount` / `retryInterval` / empty `devices` / duplicate `trackingId` | `INVALID_RETRY_CONFIG`, `EMPTY_DEVICES`, `DUPLICATE_TRACKING_ID` | `ValidationError` | `False` | `400` |
| Missing/invalid JWT or `OPS_OPERATOR` capability | `UNAUTHENTICATED` / `FORBIDDEN` | `AuthenticationError` / `AuthorizationError` | `False` | `401` / `403` |
| Duplicate `requestId` with different canonical fingerprint | `DUPLICATE_REQUEST_ID_CONFLICT` | `ConflictError` | `False` | `409` |
| `len(devices) > policy.max_bulk_devices` | `BULK_LIMIT_EXCEEDED` | `PayloadTooLargeError` | `False` | `413` |
| Request-rate / active-batch concurrency throttle exceeded | `RATE_LIMIT_EXCEEDED` | `RateLimitedError` | `True` | `429` |
| PostgreSQL or Temporal unavailable | `OPS_STORE_UNAVAILABLE` / `TEMPORAL_UNAVAILABLE` | `TransientError` | `True` | `503` |

#### Asynchronous HESDB Errors (`ProfileReadErrorCode(StrEnum)`)

| Error Code | `seedwork` Error Class | `retryable` (HESDB) | Cause & Outcome |
|---|---|---|---|
| `DEVICE_NOT_FOUND` | `NotFoundError` | `False` (`FAILED`) | `deviceId` absent in `meter_assets`/`meter_hes_bindings` or HESDB 404 |
| `PROFILE_NOT_SUPPORTED` | `ValidationError` | `False` (`FAILED`) | HESDB reports `1.0.99.2.0.255` unsupported for meter |
| `AUTHENTICATION_FAILED` | `UpstreamFailureError` | `False` (`FAILED`) | Upstream HESDB HTTP `401`/`403` |
| `DATA_NOT_AVAILABLE` | `TransientError` (retrying) / `NotFoundError` (terminal) | **Policy-driven** | Daily captures not yet landed in HESDB before deadline |
| `COMMUNICATION_FAILURE` | `TransientError` | `True` | HESDB HTTP `5xx` or network failure |
| `METER_RESPONSE_TIMEOUT` | `TransientError` | `True` | HESDB request exceeded `attempt_timeout_seconds` |
| `INTERNAL_ERROR` | `UpstreamFailureError` / `InternalError` | Bounded | Unexpected ZONOS response envelope or schema failure |
| `PARTIAL_DATA_AVAILABLE` | Typed outcome (non-error) | `False` (`PARTIAL_SUCCESS`) | Subset of requested daily dates returned (e.g., 6 of 10 days) |
| `COMMAND_EXPIRED` | Typed deadline outcome | `False` (`EXPIRED`) | Hard `expiryTimestamp` reached before completion |
| `METER_NOT_REACHABLE` | `TransientError` | `True` | Catalog completeness; upstream HES device error |

---

## 5. Master-Data Resolution & Transformation Contract

| Master Data Table / Registry | Columns Read | Role in `DAILY_LOAD_PROFILE / HESDB` |
|---|---|---|
| `meter_hes_bindings` | `meter_serial`, `hes_vendor`, `hes_endpoint_key`, `hes_device_id`, `source_connection_id` | Routes `deviceId` to ZONOS HESDB connection & external `hes_device_id` |
| `meter_assets` (`is_current = true`) | `meter_serial`, `iana_timezone`, `lifecycle_status` | Supplies `iana_timezone` for midnight local-day formatting (`Asia/Kolkata` fallback) |
| `connections` | `id`, `slug`, `category` (`HES` / `MDM` / `MESSAGING`), `protocol` (`REST` / `KAFKA`), `endpoint_url`, `auth_type`, `secret_ref`, `config_json` | Resolves HESDB endpoint and destination Kafka broker (`protocol == KAFKA`) |
| `obis_code_definitions` (TTL-cached) | `obis_code_canonical`, `obis_code_dotted`, `display_name`, `plain_english_description`, `unit`, `is_diagnostic_sentinel` | Normalizes dash-colon → dotted OBIS and drives plain-English UI rendering ([OBIS Code Catalog](../../obis-code-catalog.md)) |
| `policies` (`energy.profile_read`) | `iana_timezone`, `default_retry_interval_mins`, `attempt_timeout_seconds`, `max_bulk_devices`, `destination_kafka_connection_slug`, `publish_status_topic` | Runtime operational defaults |

### Daily Load Profile Register & Window Semantics
- **Window Filtering (`[startDate, endDate)`):** Each daily capture timestamp (`capturedAt` UTC) is converted to `ZoneInfo(tz)` (e.g., `2026-10-14T18:30:00Z → 2026-10-15T00:00:00` IST) and retained iff `startDate <= meterDateTime < endDate`.
- **Expected Daily Registers (pre-seeded in `obis_code_definitions`):** `1.0.1.8.0.255` (Total Electricity Imported, `kWh`), `1.0.9.8.0.255` (Total Apparent Energy Imported, `kVAh`), plus any export/reactive/TOU registers returned by the meter.
- **Partial Detection:** When a multi-day window (e.g., 10 days) returns fewer non-zero daily captures than expected and HES flags incomplete coverage, status is `PARTIAL_SUCCESS` with `error.code = PARTIAL_DATA_AVAILABLE`.
- **Outbound Envelope:** `profile = "DAILY_LOAD_PROFILE"`, `profileObis = "1.0.99.2.0.255"`, `responseFrom = "HESDB"`. *(Note: per the functional spec, HESDB daily capture register list requires final confirmation with the HES team before production cutover.)*

---

## 6. Database Schema & Scalability Guarantees (`0003_energy_profile_reads.py`)

- **Alembic Chain:** `revision = "energy_0003"`, `down_revision = "energy_0002"` (following `0002_energy_obis_catalog.py`). Zero `tenant_id` columns in dedicated utility cells.

```mermaid
erDiagram
    profile_read_batches ||--o{ profile_read_commands : "contains (1..N)"
    profile_read_batches {
        varchar id PK "ig_prb_..."
        varchar source_system "UK1 part 1"
        varchar request_id "UK1 part 2"
        char request_fingerprint_sha256 "64-char SHA-256"
        varchar profile_name "DAILY_LOAD_PROFILE"
        varchar profile_obis "1.0.99.2.0.255"
        varchar command_to "HESDB"
        timestamptz start_date_utc "inclusive"
        timestamptz end_date_utc "exclusive"
        timestamptz expiry_at_utc "nullable"
        integer retry_count_limit "nullable = time-based"
        integer retry_interval_seconds
        integer total_devices
        varchar status "RECEIVED|PROCESSING|COMPLETED|PARTIAL|FAILED|EXPIRED"
        varchar temporal_workflow_id "profile-read:{batch_id}"
    }
    profile_read_commands {
        varchar id PK "ig_prc_..."
        varchar batch_id FK "indexed"
        varchar device_id "meter_serial"
        varchar tracking_id "UK(batch_id, tracking_id)"
        varchar status "PENDING|DISPATCHING|RETRY_SCHEDULED|SUCCESS|PARTIAL_SUCCESS|NO_DATA|FAILED|EXPIRED"
        integer attempts_used
        timestamptz next_attempt_at_utc "keyset index WHERE NOT NULL"
        timestamptz dispatch_lease_expires_at_utc "nullable; stale-lease reclaim"
        varchar bronze_uri
        varchar delivery_ledger_id
        varchar error_code
    }
```

- **Idempotency:** `UNIQUE (source_system, request_id)` + `request_fingerprint_sha256`; `UNIQUE (batch_id, tracking_id)`.
- **Keyset & Lease Indexes:** `(batch_id, next_attempt_at_utc, id) WHERE next_attempt_at_utc IS NOT NULL` and `(batch_id, dispatch_lease_expires_at_utc) WHERE status = 'DISPATCHING'`.
- **Kafka Deduplication & Enums:** `DeliveryExecutorPort` key `pr:{batch_id}:{tracking_id}:terminal` (`entity_type=EnergyEntity.PROFILE_READ_COMMAND`, `contains_pii=False`, `EnergyIdPrefix.PROFILE_READ_BATCH` / `PROFILE_READ_COMMAND`, `EnergyEntity.PROFILE_READ_COMMAND.explorer_key` with `connection_scoped=False`); consumer key `requestId + trackingId + deviceId + profileObis + profileData[].meterDateTime`.

---

## 7. 3-Root Option A Module Layout & Acyclic Dependency DAG

```mermaid
flowchart LR
    ZC["connectors.apps.zonos.entities.profiles<br/>(pure read-only fetch_hesdb_profile)"] --> SW["seedwork"] & HC["http_client"] & RP["http_client.response_parsing"]
    DOM["energy.domain<br/>(models/obis, models/profile_read,<br/>rules/profile_read_rules, policies/profile_read,<br/>entity_specs_profile)"] --> SW & POL["policies"] & RT["runtime.entity_specs"]
    MAP["energy.mappers<br/>(zonos/profile_mapper,<br/>mdms_profile_kafka/serializer)"] --> SW & DOM
    DAT["energy.data<br/>(tables/_profile_reads,<br/>repositories/profile_read_repository,<br/>migrations/0003_energy_profile_reads)"] --> SW & DB["database"] & DOM
    UC_CORE["energy.use_cases.profile_read<br/>(contracts, ports, workflow, activities,<br/>commands, routes)"] --> SW & RT & CON["connections.ports"] & HA["http_api"] & DL["delivery_ledger"] & ST["storage"] & DOM & MAP & DAT
    UC_WIRE["energy.use_cases.profile_read.wiring<br/>(OCP HesProfileReaderPort registry)"] --> UC_CORE & ZC
    MAN["energy.manifest"] --> RT & DOM & MAP & UC_CORE
```

- **Activity Tiers:** `@activity_tier(ActivityQueueTarget.DEFAULT)` on `load_due_chunk`, `publish_expired_outcomes`, `finalize_batch`; `@activity_tier(ActivityQueueTarget.EGRESS)` on `execute_hesdb_chunk`.
- **Manifest Hooks:** `ENERGY_PASSTHROUGH_MODULES`, `ENERGY_WORKFLOW_CATALOG`, `ENERGY_DELIVERY_WORKFLOW_ID_RULES`, `ENERGY_WORKFLOW_PRESENTATION_RULES` (`profile-read:`), `PROFILE_READ_COMMANDS_SPEC` (`connection_scoped=False`), and `EnergyApiState.profile_read_repo`.

---

## 8. Local Kubernetes Simulation & Verification Plan

```mermaid
flowchart LR
    subgraph SimNS["Namespace: integrena-simulators (Local-Only Overlay)"]
        Verifier["mdms-profile-verifier"]
        ZonosSim["integrena-simulators:9100<br/>POST /api/dbread/profiles/read"]
    end
    subgraph CellNS["Namespace: integrena-cell (Production Chart)"]
        API["integrena-api"]
        WRK["integrena-worker"]
        PG[("PostgreSQL 16")]
        TMP["Temporal"]
        RP["Redpanda (Topic: DAILY_LOAD_PROFILE)"]
        RFS["RustFS (Bronze WORM)"]
    end
    subgraph ObsNS["Namespace: integrena-observability"]
        OO["OpenObserve (OTLP)"]
    end

    Verifier -->|"POST /api/v1/cmd/bulk/profile/async (DAILY_LOAD_PROFILE, HESDB)"| API
    API --> PG & TMP
    WRK --> PG & TMP & RFS
    WRK -->|"POST /api/dbread/profiles/read (1-0:99.2.0*255)"| ZonosSim
    WRK -->|"Produce UTF-8 JSON array (key=deviceId)"| RP
    Verifier -->|"Consume DAILY_LOAD_PROFILE & reconcile"| RP
    API & WRK -.->|"Traces & Logs"| OO
```

### 5-Layer Verification Scenarios
1. **L1 Pure Unit:** `[startDate, endDate)` daily boundary inclusion/exclusion (midnight IST UTC+5:30), 5 retry/expiry cases, OBIS normalization (`1.0.1.8.0.255`, `1.0.9.8.0.255`).
2. **L2 Contract & Golden:** Multi-day `profileData[]` JSON array parity, `responseFrom == "HESDB"`, HTTP `202` (including post-`503` replay recovery)/`400` MDMS envelope/`401`/`403`/`409`/`413`/`503`.
3. **L3 Temporal Time-Skipping & Replayer:** `DATA_NOT_AVAILABLE` retry-then-succeed, stale `DISPATCHING` lease reclaim, expiry → `EXPIRED`, golden Replayer history.
4. **L4 PG16 `SAVEPOINT` Integration:** Idempotent `202` replay, `409` conflict, 1K chunked inserts, keyset fetch & lease reclaim, `DeliveryExecutionRequest` JSON-array + `JsonDict` audit wrapper, Data Explorer listing (`connection_scoped=False`).
5. **L5 Live `kind-integrena-local` E2E:** Multi-device chaos batch (`OK`, `FAIL_ONCE_THEN_OK`, `PARTIAL_DATA`, `NO_DATA`, `DEVICE_NOT_FOUND`, `EXPIRED`) reconciled on topic `DAILY_LOAD_PROFILE` with OpenObserve traces.

---

## 9. Policy Defaults Requiring Confirmation

| # | Decision | Proposed Default | Policy Configurable (`energy.profile_read`) |
|---|---|---|---|
| 1 | **Authentication / AuthZ** | Layer-1 OIDC JWT + Local PDP (`PlatformCapability.OPS_OPERATOR`, fail-closed `401`/`403`/`503`) | Platform AuthZ |
| 2 | **Timezone** | `Asia/Kolkata` (overridden by `MeterAsset.iana_timezone`) | Yes |
| 3 | **Date Window** | Start-inclusive, end-exclusive `[startDate, endDate)` | Domain invariant |
| 4 | **Retry Defaults & Timeout** | Default interval `15 mins`, max retry count `20`, per-attempt timeout `30s` | Yes |
| 5 | **Max Devices per Request** | `10,000` devices (`413 PayloadTooLargeError` above cap) | Yes |
| 6 | **`PROFILE_COMMAND_STATUS` Topic** | Implemented and gated by policy toggle (`publish_status_topic`) | Yes |
