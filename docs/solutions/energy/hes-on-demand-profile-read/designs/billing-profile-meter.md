# Design & Flow — Billing Profile (Meter Read)

> **Use Case:** `BILLING_PROFILE` — `Meter`  
> **Profile OBIS:** `1.0.98.1.0.255`  
> **Inbound API:** `POST /api/v1/cmd/bulk/profile/async` (`PlatformCapability.OPS_OPERATOR`)  
> **Destination Kafka Topic:** `BILLING_PROFILE` (message key: `deviceId`, encoding: UTF-8 JSON array)  
> **Functional Specification:** [use-cases/billing-profile-meter.md](../use-cases/billing-profile-meter.md)  
> **Shared Master-Data Catalog:** [OBIS Code Catalog](../../obis-code-catalog.md)

---

## 1. Scope & Architectural Principles

This document is the standalone technical design and execution flow for **Billing Profile — Meter Read**. It covers synchronous ingestion, durable command tracking, master-data resolution, Temporal orchestration, live physical-meter billing profile polling via HES, Bronze WORM archiving, canonical OBIS/timezone transformation, at-least-once Kafka publication, first-class error handling, and local Kubernetes verification.

### Non-Negotiable Invariants
1. **Live Meter-Only Execution:** This use case targets `commandTo = "Meter"` exclusively. It instructs the Head-End System to poll the physical meter over AMI/field communications for billing captures in `[startDate, endDate)` and **never** silently falls back to `HESDB`.
2. **Data Placement Boundary (Control State vs. Profile Payload — Platform-Wide Rule):**
   - **PostgreSQL 16 stores control-plane & command-tracking state ONLY** (`profile_read_batches`, `profile_read_commands`, `raw_event_audit`, `delivery_ledger`, and master data). **Zero** billing register values or profile reading rows are ever persisted in PostgreSQL, regardless of data volume.
   - **Object Storage (RustFS / S3 Bronze WORM)** stores the immutable raw HES meter-read JSON payload (`sha256`-verified, referenced by a `bronze_uri` pointer from PostgreSQL) for audit and replay.
   - **Destination Kafka (`BILLING_PROFILE`)** carries the mapped MDMS JSON array downstream.
3. **Store-Before-Forward & Crash-Safe Dispatch:** Control-plane rows (including deterministic `temporal_workflow_id = "profile-read:{batch_id}"`) commit durably to PostgreSQL **before** returning `202 Accepted` or dispatching Temporal work. On identical-fingerprint replay while `status == RECEIVED`, `start_command_workflow` is still invoked (`WorkflowAlreadyStarted` treated as `Ok`) so a prior Temporal `503` cannot orphan the batch.
4. **First-Class Errors (`Result[T, DomainError]`):** Domain rules, connectors, mappers, repositories, use cases, and activities return typed `Result[T, DomainError]` values using `core/platform/seedwork` error subclasses — **never** raising exceptions for expected validation, idempotency, master-data, communication, timeout, or Kafka failures.
5. **Zero External I/O Inside DB Transactions:** PostgreSQL transactions stay strictly short-lived; live HES meter-read HTTP calls, Bronze object writes, and Kafka publishes always execute outside open DB transactions.
6. **3-Root Option A Isolation:**
   - **Root 1 (`core/platform/*`):** Unchanged industry-agnostic capabilities (`seedwork`, `authz`, `database`, `connections`, `policies`, `delivery_ledger`, `storage`, `http_client`, `temporal`, `runtime`, `http_api`).
   - **Root 2 (`connectors/`):** Pure read-only ZONOS live meter-read client (`connectors/apps/zonos/entities/profiles.py` → `fetch_meter_profile`, depending strictly on `seedwork`, `http_client`, `http_client.response_parsing` — zero `delivery_ledger`, zero canonical domain models, zero `solutions/*` imports).
   - **Root 3 (`solutions/energy/`):** Pure domain models/rules/policies (`domain/`), pure zero-I/O mappers (`mappers/`), SQLAlchemy tables/repositories/migrations (`data/`), and vertical slice (`use_cases/profile_read/`) dispatching vendors via an OCP `HesProfileReaderPort` registry and publishing via injected `connections.ports.JsonMessagePublisherPort`.
7. **Terminal Guarantee:** Every requested `devices[]` item (`deviceId` + `trackingId`) produces a terminal UTF-8 JSON array message on topic `BILLING_PROFILE` (including `NO_DATA`, `FAILED`, and `EXPIRED` with `profileData: []` and structured `error`).

---

## 2. End-to-End Architecture & Data Flow

```mermaid
flowchart LR
    Caller["MDMS / SOA Caller"] -->|"POST /api/v1/cmd/bulk/profile/async"| Route["energy.use_cases.profile_read.routes<br/>(Raw JSON -> MDMS 400/202 Envelope)"]
    Route -->|"AuthZ (OIDC + Local PDP: OPS_OPERATOR)"| AuthZ["core/platform/authz"]
    Route -->|"1. Validate & Atomic Persist (before 202)"| PG[("PostgreSQL 16<br/>raw_event_audit,<br/>profile_read_batches,<br/>profile_read_commands")]
    Route -->|"2. Start Workflow (batch_id < 500 B)"| WF["BillingMeterProfileReadWorkflow<br/>(Temporal @workflow.defn, DEFAULT)"]

    WF -->|"3. Load keyset chunk (250 devices)<br/>@activity_tier(DEFAULT)"| ActLoad["load_due_chunk"]
    ActLoad -->|"4. Single batch lookup (IN clause)"| Master[("Master Data & Config<br/>meter_assets, meter_hes_bindings,<br/>obis_code_definitions, connections, policies")]

    WF -->|"5. Per-vendor egress bulkhead<br/>@activity_tier(EGRESS) -> egress.<vendor>"| ActExec["execute_meter_profile_chunk"]
    ActExec -->|"6. HesProfileReaderPort registry"| ZonosConn["connectors.apps.zonos.entities.profiles<br/>(fetch_meter_profile, read-only)"]
    ZonosConn -->|"7. POST /api/meter/profiles/read"| HES["External HES -> Physical Meter"]
    HES -->|"8. Raw JSON bytes (sha256)"| Bronze[("Bronze WORM Storage<br/>(RustFS / S3 via obstore)")]
    HES -->|"9. Pure ZONOS -> Canonical -> MDMS JSON"| Mappers["mappers.zonos.profile_mapper +<br/>mappers.mdms_profile_kafka.serializer"]
    Mappers -->|"10. Two-Phase Delivery Ledger"| Ledger["DeliveryExecutorPort +<br/>JsonMessagePublisherPort (connections)"]
    Ledger -->|"11. Publish raw [...] bytes (key=deviceId)"| Kafka["Destination Kafka<br/>Topic: BILLING_PROFILE<br/>(+ optional PROFILE_COMMAND_STATUS)"]
    ActExec -->|"12. Update attempt / retry / terminal state"| PG
    PG -.->|"Declarative EntityTableSpec<br/>(connection_scoped=False)"| Cockpit["Operations Cockpit Data Explorer<br/>(Layer-1 PlatformEntityCatalogService)"]
```

### Per-HES Rate-Limited Bulkhead, Kafka Resolution & Audit Contract
- **Egress Bulkhead:** Live physical-meter billing reads traverse constrained field networks (RF mesh / NB-IoT / PLC). `execute_meter_profile_chunk` is decorated with `@activity_tier(ActivityQueueTarget.EGRESS)` so workers register it on per-vendor queues (`egress.<vendor>`) with bounded `asyncio.Semaphore` concurrency.
- **Destination Kafka Lookup:** Resolved dynamically from PostgreSQL `connections` where `category in (EnergyConnectionCategory.MDM, PlatformConnectionCategory.MESSAGING)` (optionally pinned via `policy.destination_kafka_connection_slug`) **and** `protocol == ConnectionProtocol.KAFKA`, failing closed on 0 or `> 1` matches, and published via `RuntimeContext.message_publisher` (`JsonMessagePublisherPort`).
- **JSON-Array Ledger Audit:** `DeliveryExecutionRequest.payload_bytes` carries the raw UTF-8 JSON array `[ { ... } ]` published to Kafka, while `request_payload_json` stores a scrubbed `JsonDict` wrapper `{"topic": "BILLING_PROFILE", "key": device_id, "items": [...]}` (or spills to `outbound_payload_uri` above `100 KiB`).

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
    UC->>UC: Validate envelope & (BILLING_PROFILE, Meter) catalog rules
    Note over UC: profileType=PROFILES, profileName=BILLING_PROFILE, commandTo=Meter,<br/>startDate & endDate REQUIRED (startDate < endDate),<br/>retryCount non-negative integer string or omitted,<br/>devices non-empty, unique trackingIds, <= max_bulk_devices
    alt Validation fails
        UC-->>Route: Result.fail(ValidationError)
        Route-->>Caller: 400 Bad Request {requestId, result:false, data:[], message, error:{code, description}, timestamp}
    end
    alt Bulk size exceeds policy cap
        UC-->>Route: Result.fail(PayloadTooLargeError)
        Route-->>Caller: 413 Payload Too Large {requestId, result:false, data:[], error:{code:BULK_LIMIT_EXCEEDED, description}, timestamp}
    end
    UC->>UC: Compute canonical request_fingerprint_sha256
    UC->>PG: BEGIN TX: check UNIQUE(source_system, request_id)
    alt Existing request_id with identical fingerprint
        PG-->>UC: Existing batch row (status, temporal_workflow_id, ack_timestamp_utc)
        opt batch.status == RECEIVED (guards against prior Temporal 503)
            UC->>Temporal: start_command_workflow(workflow_id=batch.temporal_workflow_id)
            Temporal-->>UC: Started / AlreadyStarted (idempotent Ok)
        end
        UC-->>Route: Original 202 ack (idempotent replay)
        Route-->>Caller: 202 Accepted (zero duplicate execution)
    else Existing request_id with different fingerprint
        PG-->>UC: Fingerprint mismatch
        UC-->>Route: Result.fail(ConflictError)
        Route-->>Caller: 409 Conflict (MDMS error envelope)
    else New request_id
        UC->>PG: INSERT raw_event_audit + profile_read_batches (temporal_workflow_id=profile-read:{batch_id}) + profile_read_commands (1,000-row chunks)
        UC->>PG: COMMIT (durable acceptance BEFORE 202)
        UC->>Temporal: start_command_workflow(workflow_id=profile-read:{batch_id}, payload={batch_id, policy_key})
        Temporal-->>UC: Started / AlreadyStarted
        UC-->>Route: AcceptedAckDto
        Route-->>Caller: 202 Accepted {requestId, result:true, data:[{profileName:["BILLING_PROFILE"], commandTriggered:"Bulk"}], timestamp}
    end
```

### 3.2 Asynchronous Live Meter Billing Poll, Mapping, Retry, Expiry & Kafka Delivery

```mermaid
sequenceDiagram
    autonumber
    participant WF as BillingMeterProfileReadWorkflow
    participant Load as load_due_chunk [DEFAULT]
    participant Exec as execute_meter_profile_chunk [EGRESS]
    participant PG as PostgreSQL 16
    participant Zonos as HesProfileReaderPort (zonos)
    participant Bronze as RustFS / S3
    participant Kafka as Kafka (BILLING_PROFILE)

    loop While unfinished commands remain (continue_as_new every 200 rounds)
        WF->>Load: load_due_chunk(batch_id, now_utc, limit=250)
        Load->>PG: 1) Reclaim stale DISPATCHING leases<br/>2) Mark expired PENDING/RETRY commands EXPIRED<br/>3) Keyset SELECT & claim due commands (set lease)<br/>4) Batch lookup meter_assets + meter_hes_bindings + connections
        Load-->>WF: expired_ids + vendor_grouped_chunks + next_wake_utc

        opt Expired commands exist
            WF->>Exec: publish_expired_outcomes [DEFAULT](batch_id, expired_ids)
            Exec->>Kafka: Two-Phase DeliveryLedger -> publish raw [...] (status=EXPIRED, responseFrom=Meter, profileData=[], error.code=COMMAND_EXPIRED or last_error_code)
            Exec->>PG: Persist delivery_ledger_id + completed_at_utc
        end

        loop For each vendor chunk (task_queue = egress.<vendor>)
            WF->>Exec: execute_meter_profile_chunk(batch_id, vendor, command_ids)
            Note over Exec: Bounded asyncio.Semaphore; zero DB tx open during field-meter HTTP/S3/Kafka I/O
            alt deviceId missing in meter_assets or meter_hes_bindings
                Exec->>Kafka: Publish terminal FAILED (responseFrom=Meter, error.code=DEVICE_NOT_FOUND, profileData=[])
                Exec->>PG: Mark command FAILED
            else Meter binding resolved
                Exec->>Zonos: fetch_meter_profile(hes_device_id, profile_obis=1-0:98.1.0*255, start_utc, end_utc, timeout=min(attempt_timeout, remaining_to_expiry))
                alt Meter poll succeeds (HTTP 200 JSON)
                    Exec->>Bronze: Put raw JSON bytes (bronze/profile_read/zonos/{batch_id}/{tracking_id}_a{n}.json + sha256)
                    Exec->>Exec: Map ZONOS JSON -> CanonicalBillingCaptures -> MDMS JSON array (dotted OBIS + local TZ, responseFrom=Meter)
                    alt Hard deadline expired before publish (now >= expiry_at_utc)
                        Exec->>Kafka: Suppress stale payload; publish EXPIRED (profileData=[])
                        Exec->>PG: Mark command EXPIRED
                    else Valid before deadline
                        Exec->>Kafka: Two-Phase DeliveryLedger -> publish_json(topic=BILLING_PROFILE, key=deviceId, payload_bytes=[...])
                        opt policy.publish_status_topic == True
                            Exec->>Kafka: Publish completion summary to PROFILE_COMMAND_STATUS (key=deviceId)
                        end
                        Exec->>PG: Mark command terminal (SUCCESS / PARTIAL_SUCCESS / NO_DATA) + bronze_uri + delivery_ledger_id
                    end
                else Non-retryable error (DEVICE_NOT_FOUND, PROFILE_NOT_SUPPORTED, AUTHENTICATION_FAILED) OR retry_count exhausted
                    Exec->>Kafka: Publish terminal FAILED (responseFrom=Meter, profileData=[], error={code, message})
                    opt policy.publish_status_topic == True
                        Exec->>Kafka: Publish completion summary to PROFILE_COMMAND_STATUS
                    end
                    Exec->>PG: Mark command FAILED + error_code
                else Retryable error (METER_NOT_REACHABLE, METER_RESPONSE_TIMEOUT, COMMUNICATION_FAILURE) AND retries/expiry remain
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
    PENDING --> EXPIRED : expiryTimestamp elapsed before first poll
    PENDING --> DISPATCHING : Claimed in due chunk (lease set)
    DISPATCHING --> RETRY_SCHEDULED : Worker crash / dispatch_lease_expires_at_utc elapsed (reclaimed safely; delivery_ledger deduplicates)
    DISPATCHING --> SUCCESS : Billing cycles read from physical meter and published
    DISPATCHING --> PARTIAL_SUCCESS : Subset of requested billing cycles read and published
    DISPATCHING --> NO_DATA : Meter returned 0 billing captures in window and published
    DISPATCHING --> RETRY_SCHEDULED : Retryable meter/comm failure and retries or expiry remain
    DISPATCHING --> FAILED : Non-retryable failure or retryCount exhausted
    DISPATCHING --> EXPIRED : Hard deadline reached during poll or before publish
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
| `"5"` supplied | Supplied | 1 initial meter poll + up to 5 retries spaced by `retryInterval` (default `15 mins`). Stop at count exhaustion (`FAILED`) or deadline (`EXPIRED`), whichever occurs first. |
| `"5"` supplied | Omitted | 1 initial meter poll + up to 5 retries; no request-level expiry (bounded by policy safety ceiling). |
| Omitted | Supplied | **Time-based retries** spaced by `retryInterval` until `expiryTimestamp` (do **not** default to `0`). |
| Omitted | Omitted | Effective `retryCount = 0` — initial meter poll only. |
| `"0"` supplied | Either | Initial meter poll only; if `expiryTimestamp` is supplied, hard deadline still applies. |

- **Hard-Deadline Clamping:** Every meter poll attempt timeout is `min(policy.meter_attempt_timeout_seconds, remaining_until_expiry)`.
- **Stale Result Suppression:** If a slow meter response arrives after `expiry_at_utc`, the raw bytes are archived to Bronze for forensics, the readings are suppressed from `BILLING_PROFILE`, and terminal `EXPIRED` (`profileData: []`, preserving `last_error_code` such as `METER_NOT_REACHABLE` when applicable) is published.

### 4.3 First-Class Error Model (`Result[T, DomainError]`)

All expected failures use frozen `core/platform/seedwork/src/seedwork/errors.py` value objects (`code`, `message`, `category`, `retryable`, `remediation_hint`, `details`) — never exception-driven control flow. `profile_read/routes.py` parses raw JSON and serializes `Result.err` via a route-local MDMS envelope translator (`400` for `ValidationError`), preserving global `http_api/errors.py` `422` semantics for Cockpit endpoints.

#### Synchronous Ingestion Errors (`ProfileReadValidationErrorCode(StrEnum)`)

| Failure Condition | Typed Error Code | `seedwork` Error Class | `retryable` | HTTP Status |
|---|---|---|---|---:|
| Malformed JSON or unsupported `profileName` / `profileType` / `commandTo` | `INVALID_REQUEST_BODY`, `INVALID_PROFILE_NAME`, `INVALID_PROFILE_TYPE`, `INVALID_COMMAND_DESTINATION` | `ValidationError` | `False` | `400` |
| Missing or inverted `[startDate, endDate)` or bad timestamp | `INVALID_DATE_RANGE`, `INVALID_TIMESTAMP_FORMAT` | `ValidationError` | `False` | `400` |
| Invalid `retryCount` / `retryInterval` / empty `devices` / duplicate `trackingId` | `INVALID_RETRY_CONFIG`, `EMPTY_DEVICES`, `DUPLICATE_TRACKING_ID` | `ValidationError` | `False` | `400` |
| Missing/invalid JWT or `OPS_OPERATOR` capability | `UNAUTHENTICATED` / `FORBIDDEN` | `AuthenticationError` / `AuthorizationError` | `False` | `401` / `403` |
| Duplicate `requestId` with conflicting fingerprint | `DUPLICATE_REQUEST_ID_CONFLICT` | `ConflictError` | `False` | `409` |
| `len(devices) > policy.max_bulk_devices` | `BULK_LIMIT_EXCEEDED` | `PayloadTooLargeError` | `False` | `413` |
| Request-rate / active-batch concurrency throttle exceeded | `RATE_LIMIT_EXCEEDED` | `RateLimitedError` | `True` | `429` |
| PostgreSQL or Temporal unavailable | `OPS_STORE_UNAVAILABLE` / `TEMPORAL_UNAVAILABLE` | `TransientError` | `True` | `503` |

#### Asynchronous Meter-Poll Errors (`ProfileReadErrorCode(StrEnum)`)

| Error Code | `seedwork` Error Class | `retryable` (Meter) | Cause & Outcome |
|---|---|---|---|
| `DEVICE_NOT_FOUND` | `NotFoundError` | `False` (`FAILED`) | `deviceId` absent in `meter_assets`/`meter_hes_bindings` or HES 404 |
| `PROFILE_NOT_SUPPORTED` | `ValidationError` | `False` (`FAILED`) | Physical meter does not support OBIS `1.0.98.1.0.255` |
| `AUTHENTICATION_FAILED` | `UpstreamFailureError` | `False` (`FAILED`) | DLMS/COSEM meter or HES auth failure (isolated as upstream failure) |
| `METER_NOT_REACHABLE` | `TransientError` | `True` | Field meter offline / RF or cellular link unreachable |
| `METER_RESPONSE_TIMEOUT` | `TransientError` | `True` | No response from meter within bounded attempt timeout |
| `COMMUNICATION_FAILURE` | `TransientError` | `True` | HES `5xx`, transport reset, or field-network comm failure |
| `DATA_NOT_AVAILABLE` | `NotFoundError` | `False` (`FAILED` / `NO_DATA`) | Requested billing cycle no longer present in meter's ring buffer |
| `INTERNAL_ERROR` | `UpstreamFailureError` / `InternalError` | Bounded | Malformed vendor response or unexpected HES error |
| `PARTIAL_DATA_AVAILABLE` | Typed outcome (non-error) | `False` (`PARTIAL_SUCCESS`) | Subset of requested billing cycles returned by meter |
| `COMMAND_EXPIRED` | Typed deadline outcome | `False` (`EXPIRED`) | Hard `expiryTimestamp` elapsed before completion |

---

## 5. Master-Data Resolution & Transformation Contract

### 5.1 Master Data Required

| Master Data Table / Registry | Columns Read | Role in `BILLING_PROFILE / Meter` |
|---|---|---|
| `meter_hes_bindings` | `meter_serial`, `hes_vendor`, `hes_endpoint_key`, `hes_device_id`, `source_connection_id` | Routes `deviceId` to owning HES vendor, connection, and external `hes_device_id` (single batched `IN` query) |
| `meter_assets` (`is_current = true`) | `meter_serial`, `iana_timezone`, `lifecycle_status` | Supplies meter `iana_timezone` for local `YYYY-MM-DDTHH:mm:ss` timestamps (fallback: policy `Asia/Kolkata`) |
| `connections` | `id`, `slug`, `category` (`HES` / `MDM` / `MESSAGING`), `protocol` (`REST` / `KAFKA`), `endpoint_url`, `auth_type`, `secret_ref`, `config_json` | Resolves HES live-command REST endpoint/credentials and destination Kafka broker (`protocol == KAFKA`) |
| `obis_code_definitions` (TTL-cached `ObisCatalogProviderPort`) | `obis_code_canonical`, `obis_code_dotted`, `vendor_scope`, `display_name`, `plain_english_description`, `unit`, `is_diagnostic_sentinel` | Normalizes dash-colon `A-B:C.D.E*F` → dotted `A.B.C.D.E.F`, filters diagnostic sentinels declaratively, powers plain-English UI rendering ([OBIS Code Catalog](../../obis-code-catalog.md)) |
| `policies` (`energy.profile_read`) | `iana_timezone`, `default_retry_interval_mins`, `meter_attempt_timeout_seconds`, `max_bulk_devices`, `destination_kafka_connection_slug`, `publish_status_topic` | Runtime operational configuration |

### 5.2 Wire Mapping & Billing Register Coverage

- **Capture Timestamp (`profileData[].meterDateTime`):** Billing cycle timestamp converted from UTC to `ZoneInfo(tz)` in `YYYY-MM-DDTHH:mm:ss` format, filtered strictly to `[startDate, endDate)`.
- **Independent Maximum-Demand Timestamps (`values[].capturedDateTime`):** Preserved independently per register (e.g., `1.0.1.6.0.255` kW and `1.0.9.6.0.255` kVA carry the exact timestamp when peak demand occurred during the billing cycle, not the billing reset date).
- **Outbound Envelope:** `profile = "BILLING_PROFILE"`, `profileObis = "1.0.98.1.0.255"`, `responseFrom = "Meter"`, dotted 6-octet `register` OBIS codes.
- **Core Billing Registers (pre-seeded in `obis_code_definitions`):** `1.0.1.8.0..8.255` (`kWh`), `1.0.9.8.0..8.255` (`kVAh`), `1.0.1.6.0..8.255` (`kW`), `1.0.9.6.0..8.255` (`kVA`), `1.0.13.0.0.255` (PF, unit `1`), `1.0.2.8.0.255` (`kWh` export), `1.0.5.8.0.255..1.0.8.8.0.255` (`kvarh`).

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
        varchar profile_name "BILLING_PROFILE"
        varchar profile_obis "1.0.98.1.0.255"
        varchar command_to "Meter"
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
        varchar hes_vendor
        varchar bronze_uri
        varchar delivery_ledger_id
        varchar error_code
    }
```

- **Idempotency:** `UNIQUE (source_system, request_id)` + `request_fingerprint_sha256` on `profile_read_batches`; `UNIQUE (batch_id, tracking_id)` on `profile_read_commands`.
- **Keyset & Lease Indexes:** `(batch_id, next_attempt_at_utc, id) WHERE next_attempt_at_utc IS NOT NULL` and `(batch_id, dispatch_lease_expires_at_utc) WHERE status = 'DISPATCHING'`.
- **Temporal History Safety:** `< 500 B` workflow input + `workflow.continue_as_new` every 200 rounds.
- **Kafka Idempotency & Enums:** `DeliveryExecutorPort` key `pr:{batch_id}:{tracking_id}:terminal` (`entity_type=EnergyEntity.PROFILE_READ_COMMAND`, `contains_pii=False`, `EnergyIdPrefix.PROFILE_READ_BATCH` / `PROFILE_READ_COMMAND`, `EnergyEntity.PROFILE_READ_COMMAND.explorer_key` with `connection_scoped=False`); consumer deduplication key `requestId + trackingId + deviceId + profileObis + profileData[].meterDateTime`.

---

## 7. 3-Root Option A Module Layout & Acyclic Dependency DAG

```mermaid
flowchart LR
    ZC["connectors.apps.zonos.entities.profiles<br/>(pure read-only fetch_meter_profile)"] --> SW["seedwork"] & HC["http_client"] & RP["http_client.response_parsing"]
    DOM["energy.domain<br/>(models/obis, models/profile_read,<br/>rules/profile_read_rules, policies/profile_read,<br/>entity_specs_profile)"] --> SW & POL["policies"] & RT["runtime.entity_specs"]
    MAP["energy.mappers<br/>(zonos/profile_mapper,<br/>mdms_profile_kafka/serializer)"] --> SW & DOM
    DAT["energy.data<br/>(tables/_profile_reads,<br/>repositories/profile_read_repository,<br/>migrations/0003_energy_profile_reads)"] --> SW & DB["database"] & DOM
    UC_CORE["energy.use_cases.profile_read<br/>(contracts, ports, workflow, activities,<br/>commands, routes)"] --> SW & RT & CON["connections.ports"] & HA["http_api"] & DL["delivery_ledger"] & ST["storage"] & DOM & MAP & DAT
    UC_WIRE["energy.use_cases.profile_read.wiring<br/>(OCP HesProfileReaderPort registry)"] --> UC_CORE & ZC
    MAN["energy.manifest"] --> RT & DOM & MAP & UC_CORE
```

- **Activity Tiers:** `@activity_tier(ActivityQueueTarget.DEFAULT)` on `load_due_chunk`, `publish_expired_outcomes`, `finalize_batch`; `@activity_tier(ActivityQueueTarget.EGRESS)` on `execute_meter_profile_chunk`.
- **Manifest Hooks:** Register `energy.use_cases.profile_read.contracts` in `ENERGY_PASSTHROUGH_MODULES`, `BillingMeterProfileReadWorkflow` in `ENERGY_WORKFLOW_CATALOG`, `profile-read:` rules in `ENERGY_DELIVERY_WORKFLOW_ID_RULES` & `ENERGY_WORKFLOW_PRESENTATION_RULES`, `PROFILE_READ_COMMANDS_SPEC` (`connection_scoped=False`), and `profile_read_repo` on `EnergyApiState`.

---

## 8. Local Kubernetes Simulation & Verification Plan

```mermaid
flowchart LR
    subgraph SimNS["Namespace: integrena-simulators (Local-Only Overlay)"]
        Verifier["mdms-profile-verifier"]
        ZonosSim["integrena-simulators:9100<br/>POST /api/meter/profiles/read"]
    end
    subgraph CellNS["Namespace: integrena-cell (Production Chart)"]
        API["integrena-api"]
        WRK["integrena-worker"]
        PG[("PostgreSQL 16")]
        TMP["Temporal"]
        RP["Redpanda (Topic: BILLING_PROFILE)"]
        RFS["RustFS (Bronze WORM)"]
    end
    subgraph ObsNS["Namespace: integrena-observability"]
        OO["OpenObserve (OTLP)"]
    end

    Verifier -->|"POST /api/v1/cmd/bulk/profile/async (commandTo=Meter)"| API
    API --> PG & TMP
    WRK --> PG & TMP & RFS
    WRK -->|"POST /api/meter/profiles/read"| ZonosSim
    WRK -->|"Produce UTF-8 JSON array (key=deviceId)"| RP
    Verifier -->|"Consume BILLING_PROFILE & reconcile"| RP
    API & WRK -.->|"Traces & Logs"| OO
```

### 5-Layer Verification Scenarios
1. **L1 Pure Unit (`>= 90%` domain):** `(BILLING_PROFILE, Meter)` window validation (`startDate < endDate`), all 5 retry/expiry rules, `METER_NOT_REACHABLE` / `METER_RESPONSE_TIMEOUT` retryability, `OBIS` dotted normalization.
2. **L2 Contract & Golden:** `responseFrom == "Meter"`, multi-cycle `profileData` with independent MD `capturedDateTime` (`1.0.1.6.0.255` / `1.0.9.6.0.255`), HTTP `202` (including post-`503` replay recovery)/`400` MDMS envelope/`401`/`403`/`409`/`413`/`503`.
3. **L3 Temporal Time-Skipping & Replayer:** Virtual sleep retry after `METER_NOT_REACHABLE`, stale `DISPATCHING` lease reclaim, hard-deadline `EXPIRED` with stale-response suppression, and archived golden history verified by `simulators.replay_gate.cli`.
4. **L4 PG16 `SAVEPOINT` Integration:** Atomic replay/`409`, 1K chunked inserts, keyset chunk fetch & lease reclaim, `DeliveryExecutionRequest` JSON-array + `JsonDict` audit wrapper, and Data Explorer listing (`connection_scoped=False`).
5. **L5 Live `kind-integrena-local` E2E:** Bulk request across chaos devices (`OK`, `FAIL_ONCE_THEN_OK`, `UNREACHABLE`, `TIMEOUT`, `PARTIAL_DATA`, `DEVICE_NOT_FOUND`, `EXPIRED`) verifying `requested == terminal_received`, `responseFrom == "Meter"`, zero duplicates, Bronze WORM artifacts, and OpenObserve traces.

---

## 9. Policy Defaults Requiring Confirmation

| # | Decision | Proposed Default | Policy Configurable (`energy.profile_read`) |
|---|---|---|---|
| 1 | **Authentication / AuthZ** | Layer-1 OIDC JWT + Local PDP (`PlatformCapability.OPS_OPERATOR`, fail-closed `401`/`403`/`503`) | Platform AuthZ |
| 2 | **Timezone** | `Asia/Kolkata` (overridden by `MeterAsset.iana_timezone`) | Yes |
| 3 | **Date Window** | Start-inclusive, end-exclusive `[startDate, endDate)` | Domain invariant |
| 4 | **Retry Defaults & Live Meter Timeout** | Default interval `15 mins`, max retry count `20`, per-attempt meter timeout `45s` | Yes |
| 5 | **Max Devices per Request** | `10,000` devices (`413 PayloadTooLargeError` above cap) | Yes |
| 6 | **`PROFILE_COMMAND_STATUS` Topic** | Implemented and gated by policy toggle (`publish_status_topic`) | Yes |
