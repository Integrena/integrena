# Design & Flow — Billing Profile (HESDB Read)

> **Use Case:** `BILLING_PROFILE` — `HESDB`  
> **Profile OBIS:** `1.0.98.1.0.255`  
> **Inbound API:** `POST /api/v1/cmd/bulk/profile/async` (`PlatformCapability.OPS_OPERATOR`)  
> **Destination Kafka Topic:** `BILLING_PROFILE` (message key: `deviceId`, encoding: UTF-8 JSON array)  
> **Functional Specification:** [use-cases/billing-profile-hesdb.md](../use-cases/billing-profile-hesdb.md)  
> **Shared Master-Data Catalog:** [OBIS Code Catalog](../../obis-code-catalog.md)  
> **Vendor Reference Schema:** [db-read-profile-schema.txt](../../vendors/zonos/db-read-profile-schema.txt) | [sample-db-read-profiles.json](../../vendors/zonos/sample-db-read-profiles.json)

---

## 1. Scope & Architectural Principles

This document is the standalone technical design and execution flow for **Billing Profile — HESDB Read**. It covers end-to-end ingestion, durable persistence, master-data resolution, Temporal orchestration, ZONOS HESDB retrieval, Bronze WORM archiving, canonical OBIS/timezone transformation, at-least-once Kafka publication, observability, error/retry/expiry semantics, and local Kubernetes verification.

### Non-Negotiable Invariants
1. **HESDB-Only Execution:** This use case targets `commandTo = "HESDB"` exclusively. It retrieves stored billing captures from the Head-End System database without contacting the physical meter and **never** falls back to a live meter read.
2. **Data Placement Boundary (Control State vs. Profile Payload — Platform-Wide Rule):**
   - **PostgreSQL 16 stores control-plane & command-tracking state ONLY** (`profile_read_batches`, `profile_read_commands`, `raw_event_audit`, `delivery_ledger`, and master data). **Zero** billing register values or profile reading rows are ever persisted in PostgreSQL, regardless of data volume.
   - **Object Storage (RustFS / S3 Bronze WORM)** stores the immutable raw HESDB JSON payload (`sha256`-verified, referenced by a `bronze_uri` pointer from PostgreSQL) for audit and replay.
   - **Destination Kafka (`BILLING_PROFILE`)** carries the mapped MDMS JSON array downstream.
3. **Store-Before-Forward & Crash-Safe Dispatch:** Every accepted bulk request's control-plane rows (`raw_event_audit`, `profile_read_batches` with deterministic `temporal_workflow_id = "profile-read:{batch_id}"`, `profile_read_commands`) commit durably to PostgreSQL **before** returning `202 Accepted` or starting Temporal. On identical-fingerprint replay while `status == RECEIVED`, `SubmitBulkProfileReadUseCase` re-invokes `start_command_workflow` (treating `WorkflowAlreadyStarted` as idempotent `Ok`) so a transient `503` on attempt 1 can never orphan a batch.
4. **First-Class Errors (`Result[T, DomainError]`):** Domain rules, connectors, mappers, repositories, use cases, and activities return typed `Result[T, DomainError]` values using `core/platform/seedwork` error subclasses — **never** raising exceptions for expected validation, idempotency, master-data, timeout, HES, or Kafka failures.
5. **Zero External I/O Inside DB Transactions:** PostgreSQL transactions are strictly short-lived; HES REST calls, Bronze object writes, and Kafka publishes always execute outside open DB transactions.
6. **3-Root Option A Isolation:**
   - **Root 1 (`core/platform/*`):** Unchanged industry-agnostic capabilities (`seedwork`, `authz`, `database`, `connections`, `policies`, `delivery_ledger`, `storage`, `http_client`, `temporal`, `runtime`, `http_api`).
   - **Root 2 (`connectors/`):** Pure read-only ZONOS HESDB wire client (`connectors/apps/zonos/entities/profiles.py`, depending strictly on `seedwork`, `http_client`, `http_client.response_parsing` — zero `delivery_ledger`, zero canonical domain models, zero `solutions/*` imports).
   - **Root 3 (`solutions/energy/`):** Pure domain models/rules/policies (`domain/`), pure zero-I/O mappers (`mappers/`), SQLAlchemy tables/repositories/migrations (`data/`), and vertical slice (`use_cases/profile_read/`) dispatching vendors through an OCP `HesProfileReaderPort` registry and publishing via injected `connections.ports.JsonMessagePublisherPort`.
7. **Terminal Guarantee:** Every requested `devices[]` item (`deviceId` + `trackingId`) produces a terminal UTF-8 JSON array message on topic `BILLING_PROFILE` (including `NO_DATA`, `FAILED`, and `EXPIRED` with `profileData: []` and structured `error`).

---

## 2. End-to-End Architecture & Data Flow

```mermaid
flowchart LR
    Caller["MDMS / SOA Caller"] -->|"POST /api/v1/cmd/bulk/profile/async"| Route["energy.use_cases.profile_read.routes<br/>(Raw JSON -> MDMS 400/202 Envelope)"]
    Route -->|"AuthZ (OIDC + Local PDP: OPS_OPERATOR)"| AuthZ["core/platform/authz"]
    Route -->|"1. Validate & Atomic Persist (before 202)"| PG[("PostgreSQL 16<br/>raw_event_audit,<br/>profile_read_batches,<br/>profile_read_commands")]
    Route -->|"2. Start Workflow (batch_id < 500 B)"| WF["ProfileReadBatchWorkflow<br/>(Temporal @workflow.defn, DEFAULT)"]

    WF -->|"3. Load keyset chunk (250 devices)<br/>@activity_tier(DEFAULT)"| ActLoad["load_due_chunk"]
    ActLoad -->|"4. Single batch lookup (IN clause)"| Master[("Master Data & Config<br/>meter_assets, meter_hes_bindings,<br/>obis_code_definitions, connections, policies")]

    WF -->|"5. Per-vendor egress bulkhead<br/>@activity_tier(EGRESS) -> egress.<vendor>"| ActExec["execute_hesdb_chunk"]
    ActExec -->|"6. HesProfileReaderPort registry"| ZonosConn["connectors.apps.zonos.entities.profiles<br/>(fetch_hesdb_profile, read-only)"]
    ZonosConn -->|"7. POST /api/dbread/profiles/read"| HESDB["ZONOS HESDB"]
    HESDB -->|"8. Raw JSON bytes (sha256)"| Bronze[("Bronze WORM Storage<br/>(RustFS / S3 via obstore)")]
    HESDB -->|"9. Pure ZONOS -> Canonical -> MDMS JSON"| Mappers["mappers.zonos.profile_mapper +<br/>mappers.mdms_profile_kafka.serializer"]
    Mappers -->|"10. Two-Phase Delivery Ledger"| Ledger["DeliveryExecutorPort +<br/>JsonMessagePublisherPort (connections)"]
    Ledger -->|"11. Publish raw [...] bytes (key=deviceId)"| Kafka["Destination Kafka<br/>Topic: BILLING_PROFILE<br/>(+ optional PROFILE_COMMAND_STATUS)"]
    ActExec -->|"12. Update command attempt / terminal state"| PG
    PG -.->|"Declarative EntityTableSpec<br/>(connection_scoped=False)"| Cockpit["Operations Cockpit Data Explorer<br/>(Layer-1 PlatformEntityCatalogService)"]
```

### Destination Kafka Resolution & Two-Phase JSON-Array Audit Contract
- **Connection Lookup (Zero Magic Categories):** Destination Kafka is resolved dynamically from PostgreSQL `connections` matching `category in (ConnectionCategory.MDM, ConnectionCategory.MESSAGING)` (optionally pinned by `policy.destination_kafka_connection_slug`) **and** `protocol == ConnectionProtocol.KAFKA`, failing closed on 0 or ambiguous (`> 1`) active matches. Activities publish through injected `RuntimeContext.message_publisher` (`connections.ports.JsonMessagePublisherPort`), backed at the worker Composition Root by `ConnectionBrokerPool`.
- **`DeliveryExecutionRequest` JSON-Array Contract:** Live `delivery_ledger.domain.DeliveryExecutionRequest` requires `request_payload_json` to be a `JsonDict | None` (never a `list`). Therefore, `payload_bytes` carries the exact UTF-8 JSON array `[ { ... } ]` (hashed for `payload_sha256` and sent verbatim via `publish_json`), while `request_payload_json` records a scrubbed `JsonDict` audit wrapper `{"topic": "BILLING_PROFILE", "key": device_id, "items": [...]}` (or spills to `outbound_payload_uri` when `> 100 KiB`).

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
    Route->>PDP: Verify JWT + PlatformCapability.OPS_OPERATOR (fail-closed)
    alt Missing / invalid auth or unwired PDP
        PDP-->>Route: 401 / 403 / 503
        Route-->>Caller: Structured error response
    end
    PDP-->>Route: AuthenticatedOperator
    Route->>Route: Parse raw JSON body (avoid FastAPI 422; malformed JSON -> ValidationError)
    Route->>UC: execute(SubmitBulkProfileReadCommand)
    UC->>UC: Validate request envelope & (BILLING_PROFILE, HESDB) catalog rules
    Note over UC: profileType=PROFILES, profileName=BILLING_PROFILE, commandTo=HESDB,<br/>startDate & endDate required (startDate < endDate),<br/>retryCount non-negative integer string or omitted,<br/>devices non-empty, unique trackingIds, <= max_bulk_devices
    alt Validation fails
        UC-->>Route: Result.fail(ValidationError)
        Route-->>Caller: 400 Bad Request {requestId, result:false, data:[], message, error:{code, description}, timestamp}
    end
    alt Bulk size exceeds configured limit
        UC-->>Route: Result.fail(PayloadTooLargeError)
        Route-->>Caller: 413 Payload Too Large {requestId, result:false, data:[], error:{code:BULK_LIMIT_EXCEEDED, description}, timestamp}
    end
    UC->>UC: Compute canonical request_fingerprint_sha256
    UC->>PG: BEGIN TX: lookup UNIQUE(source_system, request_id)
    alt Existing request_id with identical fingerprint
        PG-->>UC: Existing batch row (status, temporal_workflow_id, ack_timestamp_utc)
        opt batch.status == RECEIVED (guards against prior Temporal 503)
            UC->>Temporal: start_command_workflow(workflow_id=batch.temporal_workflow_id)
            Temporal-->>UC: Started / AlreadyStarted (idempotent Ok)
        end
        UC-->>Route: Original 202 acknowledgement (idempotent replay)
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

### 3.2 Asynchronous HESDB Read, Mapping, Retry, Expiry & Kafka Delivery

```mermaid
sequenceDiagram
    autonumber
    participant WF as ProfileReadBatchWorkflow
    participant Load as load_due_chunk [DEFAULT]
    participant Exec as execute_hesdb_chunk [EGRESS]
    participant PG as PostgreSQL 16
    participant Zonos as HesProfileReaderPort (zonos)
    participant Bronze as RustFS / S3
    participant Kafka as Kafka (BILLING_PROFILE)

    loop While unfinished commands remain (continue_as_new every 200 rounds)
        WF->>Load: load_due_chunk(batch_id, now_utc, limit=250)
        Load->>PG: 1) Reclaim stale DISPATCHING rows (dispatch_lease_expires_at_utc <= now_utc)<br/>2) Mark expired PENDING/RETRY rows as EXPIRED<br/>3) Keyset SELECT & claim due commands (set DISPATCHING + dispatch_lease_expires_at_utc)<br/>4) Batch lookup meter_assets + meter_hes_bindings + connections
        Load-->>WF: expired_ids + vendor_grouped_chunks + next_wake_utc

        opt Expired commands exist
            WF->>Exec: publish_expired_outcomes [DEFAULT](batch_id, expired_ids)
            Exec->>Kafka: Two-Phase DeliveryLedger -> publish raw [...] (status=EXPIRED, profileData=[], error.code=COMMAND_EXPIRED or last_error_code)
            Exec->>PG: Persist delivery_ledger_id + completed_at_utc
        end

        loop For each vendor chunk (task_queue = egress.<vendor>)
            WF->>Exec: execute_hesdb_chunk(batch_id, vendor, command_ids)
            Note over Exec: Bounded asyncio.Semaphore; zero DB tx open during HTTP/S3/Kafka I/O
            alt deviceId missing in meter_assets or meter_hes_bindings
                Exec->>Kafka: Publish terminal FAILED (error.code=DEVICE_NOT_FOUND, profileData=[])
                Exec->>PG: Mark command FAILED
            else Meter binding resolved
                Exec->>Zonos: fetch_hesdb_profile(hes_device_id, profile_obis=1-0:98.1.0*255, start_utc, end_utc, timeout=min(attempt_timeout, remaining_to_expiry))
                alt ZONOS returns HTTP 200 JSON payload
                    Exec->>Bronze: Put raw JSON bytes (bronze/profile_read/zonos/{batch_id}/{tracking_id}_a{n}.json + sha256)
                    Exec->>Exec: Map ZONOS JSON -> CanonicalBillingCaptures -> MDMS JSON array (dotted OBIS + local TZ)
                    alt Hard deadline expired before publish (now >= expiry_at_utc)
                        Exec->>Kafka: Suppress stale payload; publish EXPIRED (profileData=[])
                        Exec->>PG: Mark command EXPIRED
                    else Valid before deadline
                        Note over Exec: 0 captures -> status=NO_DATA; partial -> PARTIAL_SUCCESS + PARTIAL_DATA_AVAILABLE; full -> SUCCESS
                        Exec->>Kafka: Two-Phase DeliveryLedger -> publish_json(topic=BILLING_PROFILE, key=deviceId, payload_bytes=[...])
                        opt policy.publish_status_topic == True
                            Exec->>Kafka: Publish completion summary to PROFILE_COMMAND_STATUS (key=deviceId)
                        end
                        Exec->>PG: Mark command terminal + bronze_uri + delivery_ledger_id + records_published
                    end
                else Non-retryable error (DEVICE_NOT_FOUND, PROFILE_NOT_SUPPORTED, AUTHENTICATION_FAILED) OR retry_count exhausted
                    Exec->>Kafka: Publish terminal FAILED (profileData=[], error={code, message})
                    opt policy.publish_status_topic == True
                        Exec->>Kafka: Publish completion summary to PROFILE_COMMAND_STATUS
                    end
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

## 4. Device Command State Machine & Retry/Expiry Logic

### 4.1 Per-Device State Machine (With Crash-Recovery Lease)

```mermaid
stateDiagram-v2
    [*] --> PENDING : Batch committed (202 Accepted)
    PENDING --> EXPIRED : expiryTimestamp elapsed before first attempt
    PENDING --> DISPATCHING : Claimed in due chunk (lease set)
    DISPATCHING --> RETRY_SCHEDULED : Worker crash / dispatch_lease_expires_at_utc elapsed (reclaimed safely; delivery_ledger deduplicates)
    DISPATCHING --> SUCCESS : Billing captures retrieved and published
    DISPATCHING --> PARTIAL_SUCCESS : Subset of requested billing cycles retrieved and published
    DISPATCHING --> NO_DATA : HESDB returned empty array (0 captures) and published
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
| Omitted | Supplied | **Time-based retries** spaced by `retryInterval` until `expiryTimestamp` (do **not** default to `0`). |
| Omitted | Omitted | Effective `retryCount = 0` — initial attempt only. |
| `"0"` supplied | Either | Initial attempt only; if `expiryTimestamp` is supplied, hard deadline still applies. |

- **Timeout Clamping:** Each HESDB HTTP attempt timeout is `min(policy.attempt_timeout_seconds, remaining_until_expiry)`.
- **Stale Result Suppression:** If `clock() >= expiry_at_utc` after the HTTP response returns, the data is archived to Bronze for audit forensics, **suppressed** from `BILLING_PROFILE`, and a terminal `EXPIRED` message with `profileData: []` is published instead.

### 4.3 First-Class Error Model (`Result[T, DomainError]`)

All expected failures across synchronous ingestion and asynchronous execution are modeled as immutable typed value objects (`core/platform/seedwork/src/seedwork/errors.py`). `POST /api/v1/cmd/bulk/profile/async` parses raw JSON and serializes `Result.err` via a route-local MDMS envelope translator (`{requestId, result: false, data: [], message, error: {code, description}, timestamp}`), mapping `ValidationError` to HTTP **`400`** without modifying platform-wide `http_api/errors.py` `422` behavior.

#### Synchronous Ingestion Error Mapping (`ProfileReadValidationErrorCode(StrEnum)`)

| Failure Condition | Typed Error Code | `seedwork` Error Class | `retryable` | HTTP Status |
|---|---|---|---|---:|
| Malformed JSON or unsupported `profileName` / `profileType` / `commandTo` | `INVALID_REQUEST_BODY`, `INVALID_PROFILE_NAME`, `INVALID_PROFILE_TYPE`, `INVALID_COMMAND_DESTINATION` | `ValidationError` | `False` | `400` |
| Missing or inverted `[startDate, endDate)` or bad timestamp | `INVALID_DATE_RANGE`, `INVALID_TIMESTAMP_FORMAT` | `ValidationError` | `False` | `400` |
| Invalid `retryCount` / `retryInterval` / empty `devices` / duplicate `trackingId` | `INVALID_RETRY_CONFIG`, `EMPTY_DEVICES`, `DUPLICATE_TRACKING_ID` | `ValidationError` | `False` | `400` |
| Missing/invalid JWT or missing `OPS_OPERATOR` capability | `UNAUTHENTICATED` / `FORBIDDEN` | `AuthenticationError` / `AuthorizationError` | `False` | `401` / `403` |
| Duplicate `requestId` with different canonical fingerprint | `DUPLICATE_REQUEST_ID_CONFLICT` | `ConflictError` | `False` | `409` |
| `len(devices) > policy.max_bulk_devices` | `BULK_LIMIT_EXCEEDED` | `PayloadTooLargeError` | `False` | `413` |
| Request-rate / active-batch concurrency throttle exceeded | `RATE_LIMIT_EXCEEDED` | `RateLimitedError` | `True` | `429` |
| PostgreSQL or Temporal temporarily unavailable | `OPS_STORE_UNAVAILABLE` / `TEMPORAL_UNAVAILABLE` | `TransientError` | `True` | `503` |

#### Asynchronous Device-Command Error Mapping (`ProfileReadErrorCode(StrEnum)`)

| Error Code | `seedwork` Error Class | `retryable` (HESDB) | Cause & Outcome |
|---|---|---|---|
| `DEVICE_NOT_FOUND` | `NotFoundError` | `False` (`FAILED`) | `deviceId` absent in `meter_assets`/`meter_hes_bindings` or HESDB 404 |
| `PROFILE_NOT_SUPPORTED` | `ValidationError` | `False` (`FAILED`) | HESDB reports billing profile unsupported for meter |
| `AUTHENTICATION_FAILED` | `UpstreamFailureError` | `False` (`FAILED`) | Upstream HESDB HTTP `401`/`403` (isolated as upstream failure, never leaked as API 401) |
| `DATA_NOT_AVAILABLE` | `TransientError` (retrying) / `NotFoundError` (terminal) | **Policy-driven** | Billing cycle not yet landed in HESDB before count/deadline |
| `COMMUNICATION_FAILURE` | `TransientError` | `True` | HESDB HTTP `5xx`, connection reset, DNS/TLS error |
| `METER_RESPONSE_TIMEOUT` | `TransientError` | `True` | HESDB request exceeded `attempt_timeout_seconds` |
| `INTERNAL_ERROR` | `UpstreamFailureError` / `InternalError` | Bounded | Unexpected ZONOS response envelope or schema failure (`success: false`) |
| `PARTIAL_DATA_AVAILABLE` | Typed outcome (non-error) | `False` (`PARTIAL_SUCCESS`) | Only part of the requested billing cycles was returned |
| `COMMAND_EXPIRED` | Typed deadline outcome | `False` (`EXPIRED`) | Hard `expiryTimestamp` reached before completion |
| `METER_NOT_REACHABLE` | `TransientError` | `True` | Catalog completeness; upstream HES device communication error |

---

## 5. Master-Data Resolution & ZONOS-to-MDMS Transformation Contract

### 5.1 Master Data Required

| Master Data Table / Registry | Columns Read | Role in `BILLING_PROFILE / HESDB` |
|---|---|---|
| `meter_hes_bindings` | `meter_serial`, `hes_vendor`, `hes_endpoint_key`, `hes_device_id`, `source_connection_id` | Maps MDMS `deviceId` → HES vendor (`zonos`), connection ID, and vendor `hes_device_id` in one batched `IN (...)` query |
| `meter_assets` (`is_current = true`) | `meter_serial`, `iana_timezone`, `lifecycle_status` | Provides meter `iana_timezone` for local timestamp conversion (fallback: policy default `Asia/Kolkata`) |
| `connections` | `id`, `slug`, `category` (`HES` / `MDM` / `MESSAGING`), `protocol` (`REST` / `KAFKA`), `endpoint_url`, `auth_type`, `secret_ref`, `config_json` | Supplies HESDB REST endpoint/credentials and destination Kafka broker connection (`protocol == KAFKA`) |
| `obis_code_definitions` (via TTL-cached `ObisCatalogProviderPort`) | `obis_code_canonical`, `obis_code_dotted`, `vendor_scope`, `display_name`, `plain_english_description`, `unit`, `is_diagnostic_sentinel` | Resolves ZONOS dash-colon `A-B:C.D.E*F` → strictly validated 6-octet dotted `A.B.C.D.E.F`, flags vendor diagnostic sentinels declaratively, and powers plain-English UI rendering ([OBIS Code Catalog](../../obis-code-catalog.md)) |
| `policies` (`energy.profile_read`) | `iana_timezone`, `default_retry_interval_mins`, `attempt_timeout_seconds`, `max_bulk_devices`, `destination_kafka_connection_slug`, `publish_status_topic`, `include_vendor_diagnostic_registers` | Runtime operational configuration (editable in Platform Policy Registry) |

### 5.2 Exact ZONOS Wire Payload → MDMS Kafka Payload Mapping

Grounded directly in [db-read-profile-schema.txt](../../vendors/zonos/db-read-profile-schema.txt) and [sample-db-read-profiles.json](../../vendors/zonos/sample-db-read-profiles.json):

| ZONOS HESDB JSON Field | Transformation Rule | Outbound Kafka JSON Field (`BILLING_PROFILE`) |
|---|---|---|
| Top-level `[{ "success": true, "value": [...] }]` | Validate array of envelopes; `success: false` → `INTERNAL_ERROR` / vendor error; empty `value: []` → `status: "NO_DATA"`, `profileData: []` | Outer JSON array `[ { ... } ]` (1 element per `deviceId` + `trackingId`) |
| `value[].capturedAt` (UTC ISO-8601, e.g. `"2026-10-31T18:30:00Z"`) | Parse aware UTC → convert to `ZoneInfo(tz)` (`Asia/Kolkata` UTC+5:30) → format `YYYY-MM-DDTHH:mm:ss` (`"2026-11-01T00:00:00"`); filter strictly within `[startDate, endDate)` | `profileData[].meterDateTime` |
| `value[].meteredValues[].registerId` (e.g. `"1-0:1.8.0*255"`) | `ObisCode.parse(raw).dotted` → `"1.0.1.8.0.255"` (6 decimal octets `0..255`; hyphen/colon/asterisk never emitted) | `profileData[].values[].register` |
| `value[].meteredValues[].measuredAt` (e.g. `"2026-10-07T03:00:00Z"` for MD `1-0:1.6.0*255`) | Parse aware UTC → convert to `ZoneInfo(tz)` → `"2026-10-07T08:30:00"` (preserves independent max-demand capture time!) | `profileData[].values[].capturedDateTime` |
| `value[].meteredValues[].value` | Preserve numeric / string / bool / null precision unchanged | `profileData[].values[].value` |
| `value[].meteredValues[].unit` | Preserve unit verbatim (`"kWh"`, `"kVAh"`, `"kW"`, `"kVA"`, `"kvarh"`, `"min"`, `"1"` for dimensionless PF) | `profileData[].values[].unit` |
| Sentinel `"255-255:255.255.255*255"` (observed in `sample-db-read-profiles.json:163`) | Flagged declaratively via `obis_code_definitions.is_diagnostic_sentinel = true` — excluded by default unless policy `include_vendor_diagnostic_registers = true` (never fails the billing capture; preserved in Bronze WORM) | Omitted by default (or `"255.255.255.255.255.255"` if enabled) |
| Batch metadata + clock | Echo `requestId`, `trackingId`, `deviceId`; set `profile="BILLING_PROFILE"`, `profileObis="1.0.98.1.0.255"`, `responseFrom="HESDB"`, `hesDateTime` in target TZ | Top-level envelope fields |

### 5.3 Billing Profile Register Coverage (`obis_code_definitions` Seed & Admin Extensibility)

All registers present in `sample-db-read-profiles.json` are pre-seeded in `obis_code_definitions` with original plain-English names/descriptions (and utility admins can add or override vendor-specific registers via the Operations Cockpit UI without a code deploy — see [OBIS Code Catalog](../../obis-code-catalog.md)):
- `1.0.1.8.0.255` through `1.0.1.8.8.255` — Total & Tariff 1–8 Electricity Imported (`kWh`)
- `1.0.9.8.0.255` through `1.0.9.8.8.255` — Total & Tariff 1–8 Apparent Energy Imported (`kVAh`)
- `1.0.1.6.0.255` through `1.0.1.6.8.255` — Peak Power Demand Active (`kW`, independent `capturedDateTime`)
- `1.0.9.6.0.255` through `1.0.9.6.8.255` — Peak Power Demand Apparent (`kVA`, independent `capturedDateTime`)
- `1.0.13.0.0.255` — Average Power Factor (`unit: "1"`)
- `1.0.2.8.0.255` — Total Electricity Exported (`kWh`)
- `1.0.5.8.0.255` .. `1.0.8.8.0.255` — Reactive Energy Q1–Q4 (`kvarh`)
- `0.0.94.91.13.255` — Cumulative Power-On Duration (`min`)
- `255.255.255.255.255.255` — Vendor Diagnostic Sentinel (`is_diagnostic_sentinel = true`, excluded from outbound billing payload by default)

---

## 6. Database Schema & Entity Relationships (`0003_energy_profile_reads.py`)

- **Alembic Chain:** `revision = "energy_0003"`, `down_revision = "energy_0002"` (following `0002_energy_obis_catalog.py`). Zero `tenant_id` columns in dedicated utility cells.

```mermaid
erDiagram
    profile_read_batches ||--o{ profile_read_commands : "contains (1..N)"
    profile_read_batches {
        varchar id PK "ig_prb_..."
        varchar source_system "UK1 part 1"
        varchar request_id "UK1 part 2"
        char request_fingerprint_sha256 "64-char SHA-256"
        varchar key_reference
        varchar profile_name "BILLING_PROFILE"
        varchar profile_obis "1.0.98.1.0.255"
        varchar command_to "HESDB"
        varchar priority "NORMAL"
        timestamptz start_date_utc "inclusive"
        timestamptz end_date_utc "exclusive"
        timestamptz expiry_at_utc "nullable"
        integer retry_count_limit "nullable = time-based"
        integer retry_interval_seconds
        integer total_devices
        integer succeeded_count
        integer partial_count
        integer no_data_count
        integer failed_count
        integer expired_count
        varchar status "RECEIVED|PROCESSING|COMPLETED|PARTIAL|FAILED|EXPIRED"
        varchar temporal_workflow_id "profile-read:{batch_id}"
        varchar raw_event_id
        timestamptz ack_timestamp_utc
        timestamptz created_at_utc
        timestamptz completed_at_utc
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
        varchar hes_connection_id
        varchar bronze_uri
        varchar delivery_ledger_id
        varchar status_delivery_ledger_id
        integer records_published
        varchar error_code
        text error_message
        timestamptz execution_started_at_utc
        timestamptz completed_at_utc
        timestamptz updated_at_utc
    }
```

### Indexing, Scalability & Typed Enum Registrations
- **Idempotency Constraint:** `UNIQUE (source_system, request_id)` on `profile_read_batches` + `request_fingerprint_sha256`.
- **Unique Tracking Per Request:** `UNIQUE (batch_id, tracking_id)` on `profile_read_commands`.
- **O(log N) Keyset Polling & Lease Indexes:**
  - `CREATE INDEX ix_prc_due_chunk ON profile_read_commands (batch_id, next_attempt_at_utc, id) WHERE next_attempt_at_utc IS NOT NULL;`
  - `CREATE INDEX ix_prc_stale_lease ON profile_read_commands (batch_id, dispatch_lease_expires_at_utc) WHERE status = 'DISPATCHING';`
- **Chunked Inserts:** Bulk device command inserts commit in 1,000-row chunks inside one transaction before returning `202`.
- **Temporal History Bound:** Workflow payload is `{batch_id, policy_key}` (`< 500 B`). Each loop processes up to 250 devices per chunk and triggers `workflow.continue_as_new` every 200 rounds (`< 5,000` history events).
- **Kafka Deduplication:** `DeliveryExecutorPort` idempotency key `pr:{batch_id}:{tracking_id}:terminal` (and `:status` for optional `PROFILE_COMMAND_STATUS`); downstream consumer deduplication key is `requestId + trackingId + deviceId + profileObis + profileData[].meterDateTime`.
- **Typed Enum & Manifest Additions (Zero Magic Strings):**
  - `EnergyIdPrefix`: `PROFILE_READ_BATCH = "ig_prb"`, `PROFILE_READ_COMMAND = "ig_prc"`
  - `EnergyCanonicalEntityCode` (`<= 32` chars): `PROFILE_READ_COMMAND` (paired with `entity_id` and `contains_pii=False` on delivery ledger entries)
  - `DataExplorerEntityKey`: `PROFILE_READ_COMMANDS = "profile_read_commands"` (`PROFILE_READ_COMMANDS_SPEC` with `connection_scoped=False`)
  - `ENERGY_PASSTHROUGH_MODULES`: add `"energy.use_cases.profile_read.contracts"`
  - `ENERGY_WORKFLOW_CATALOG`, `ENERGY_DELIVERY_WORKFLOW_ID_RULES`, `ENERGY_WORKFLOW_PRESENTATION_RULES`: register `energy.ProfileReadBatchWorkflow` and `profile-read:` prefix
  - `EnergyApiState`: add `profile_read_repo`

---

## 7. 3-Root Option A Module Layout & Acyclic Dependency DAG

```mermaid
flowchart LR
    ZC["connectors.apps.zonos.entities.profiles<br/>(pure read-only fetch_hesdb_profile)"] --> SW["seedwork"] & HC["http_client"] & RP["http_client.response_parsing"]
    DOM["energy.domain<br/>(models/obis.py, models/profile_read.py,<br/>rules/profile_read_rules.py, policies/profile_read.py,<br/>entity_specs_profile.py)"] --> SW & POL["policies"] & RT["runtime.entity_specs"]
    MAP["energy.mappers<br/>(zonos/profile_mapper.py,<br/>mdms_profile_kafka/serializer.py)"] --> SW & DOM
    DAT["energy.data<br/>(tables/_profile_reads.py,<br/>repositories/profile_read_repository.py,<br/>migrations/0003_energy_profile_reads.py)"] --> SW & DB["database"] & DOM
    UC_CORE["energy.use_cases.profile_read<br/>(contracts, ports, workflow, activities,<br/>commands, routes)"] --> SW & RT & CON["connections.ports"] & HA["http_api"] & DL["delivery_ledger"] & ST["storage"] & DOM & MAP & DAT
    UC_WIRE["energy.use_cases.profile_read.wiring<br/>(OCP HesProfileReaderPort registry)"] --> UC_CORE & ZC
    MAN["energy.manifest"] --> RT & DOM & MAP & UC_CORE
```

| Root / Layer | Module Path | Target LOC | Responsibility |
|---|---|---:|---|
| **Root 2 (`connectors`)** | `connectors/src/connectors/apps/zonos/entities/profiles.py` | ~200 | Pure read-only `fetch_hesdb_profile()` REST call (`POST /api/dbread/profiles/read`), timeout/SSRF/auth handling, returns raw bytes + parsed ZONOS envelope (zero `delivery_ledger`) |
| **Root 3 (`domain`)** | `solutions/energy/src/energy/domain/models/profile_read.py` | ~260 | Typed `StrEnum`s, frozen aggregates (`ProfileReadBatch`, `ProfileReadCommand`, `CanonicalProfileCapture`, `CanonicalRegisterValue`), 8-entry `PROFILE_CATALOG` |
| **Root 3 (`domain`)** | `solutions/energy/src/energy/domain/rules/profile_read_rules.py` | ~220 | Window validation (`[startDate, endDate)`), 5-case retry/expiry decision math, attempt timeout clamping, canonical SHA-256 fingerprint, error retryability |
| **Root 3 (`domain`)** | `solutions/energy/src/energy/domain/policies/profile_read.py` | ~140 | `energy.profile_read` `PolicyTypeDescriptor` registered into Platform Policy Registry |
| **Root 3 (`domain`)** | `solutions/energy/src/energy/domain/entity_specs_profile.py` | ~110 | Declarative `PROFILE_READ_COMMANDS_SPEC` (`connection_scoped=False`) for Operations Cockpit Data Explorer |
| **Root 3 (`mappers`)** | `solutions/energy/src/energy/mappers/zonos/profile_mapper.py` | ~210 | Pure ZONOS `[{success, value}]` → `tuple[CanonicalProfileCapture, ...]` with dotted OBIS and window filtering |
| **Root 3 (`mappers`)** | `solutions/energy/src/energy/mappers/mdms_profile_kafka/serializer.py` | ~200 | Pure canonical captures / errors → UTF-8 JSON array (`BILLING_PROFILE`) + `JsonDict` audit envelope + optional `PROFILE_COMMAND_STATUS` JSON |
| **Root 3 (`data`)** | `solutions/energy/src/energy/data/tables/_profile_reads.py` | ~190 | SQLAlchemy 2.0 ORM tables `profile_read_batches` & `profile_read_commands` (including `dispatch_lease_expires_at_utc`) |
| **Root 3 (`data`)** | `solutions/energy/src/energy/data/repositories/profile_read_repository.py` | ~300 | Idempotent batch create + 1K chunk inserts, stale-lease reclaim, keyset due-chunk loader, expiry transitions, terminal updates |
| **Root 3 (`data`)** | `solutions/energy/src/energy/data/migrations/0003_energy_profile_reads.py` | ~130 | Alembic migration (`revision="energy_0003"`, `down_revision="energy_0002"`) & indexes |
| **Root 3 (`use_cases`)** | `solutions/energy/src/energy/use_cases/profile_read/{__init__.py,contracts.py,ports.py}` | ~160 | 0-byte `__init__.py`; Temporal-sandbox-safe DTOs; `HesProfileReaderPort` + outbound Kafka publisher port |
| **Root 3 (`use_cases`)** | `solutions/energy/src/energy/use_cases/profile_read/workflow.py` | ~230 | `ProfileReadBatchWorkflow` (`workflow.sleep`, chunk dispatch onto `egress.<vendor>`, `continue_as_new`) |
| **Root 3 (`use_cases`)** | `solutions/energy/src/energy/use_cases/profile_read/activities.py` | ~300 | `@activity_tier(DEFAULT)`: `load_due_chunk`, `publish_expired_outcomes`, `finalize_batch`; `@activity_tier(EGRESS)`: `execute_hesdb_chunk` |
| **Root 3 (`use_cases`)** | `solutions/energy/src/energy/use_cases/profile_read/{commands.py,routes.py,wiring.py}` | ~210 each | `SubmitBulkProfileReadUseCase`, raw-JSON `POST /api/v1/cmd/bulk/profile/async` (MDMS 400/202/409/413/503 envelope), `GET /api/v1/profile-reads/{batch_id}`, OCP `MappingProxyType[str, HesProfileReaderPort]` wiring in `build_activities(RuntimeContext)` |
| **Root 3 (`manifest`)** | `solutions/energy/src/energy/manifest.py` | ~265 | Declarative registration (workflow, activities, routes, policy, passthrough, `EntityTableSpec`, delivery workflow rules) |

---

## 8. Local Kubernetes Simulation & End-to-End Verification Plan

To test **Billing Profile — HESDB Read** end-to-end inside local `kind-integrena-local` Kubernetes without touching production Helm charts (`infra/charts/integrena-cell/`):

```mermaid
flowchart LR
    subgraph SimNS["Namespace: integrena-simulators (Local-Only Overlay)"]
        Verifier["mdms-profile-verifier"]
        ZonosSim["integrena-simulators:9100<br/>POST /api/dbread/profiles/read<br/>(emits sample-db-read-profiles.json shape)"]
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

    Verifier -->|"1. POST /api/v1/cmd/bulk/profile/async"| API
    API --> PG & TMP
    WRK --> PG & TMP & RFS
    WRK -->|"2. POST /api/dbread/profiles/read"| ZonosSim
    WRK -->|"3. Produce UTF-8 JSON array (key=deviceId)"| RP
    Verifier -->|"4. Consume BILLING_PROFILE & reconcile"| RP
    API & WRK -.->|"Traces & Logs"| OO
```

### Verification Scenarios (5-Layer Pyramid + Live `kind` K8s)
1. **Layer 1 (Pure Unit — Zero Mocks, `>= 90%` Domain Coverage):**
   - `ObisCode.parse()` for both `1-0:1.8.0*255` and `1.0.1.8.0.255`, `.dotted` formatting, out-of-range rejection (`> 255`), and `255.255.255.255.255.255` sentinel classification.
   - Window validation: `startDate` & `endDate` required, `startDate < endDate`, `[startDate, endDate)` boundary inclusion/exclusion.
   - All 5 retry/expiry combinations (`retryCount` × `expiryTimestamp`), attempt timeout clamping, and stale-response suppression.
2. **Layer 2 (Contract & Golden-File):**
   - Golden mapper test consuming the exact `docs/solutions/energy/vendors/zonos/sample-db-read-profiles.json` fixture and asserting `meterDateTime == "2026-11-01T00:00:00"`, independent MD `capturedDateTime == "2026-10-07T08:30:00"` for `1.0.1.6.0.255`/`1.0.9.6.0.255`, dotted OBIS on every register, and valid UTF-8 JSON array output.
   - HTTP contract tests for `202` accepted, `202` idempotent replay (including recovery after simulated Temporal `503` on attempt 1), `400` MDMS envelope on malformed JSON & validation errors (verifying zero FastAPI `422` leak), `401`/`403` fail-closed AuthZ, `409` conflicting duplicate `requestId`, `413` bulk cap, and `503` unwired store.
3. **Layer 3 (Temporal Time-Skipping & Replayer Determinism):**
   - `WorkflowEnvironment.start_time_skipping()` testing: immediate `SUCCESS`, `FAIL_ONCE_THEN_OK` (15-min virtual sleep retry), retry exhaustion (`FAILED`), hard expiry (`EXPIRED`), stale `DISPATCHING` lease reclaim, and `continue_as_new`.
   - Archived golden history in `simulators/fixtures/temporal_histories/` passing `simulators.replay_gate.cli`.
4. **Layer 4 (PostgreSQL 16 `SAVEPOINT` Integration):**
   - Atomic `UNIQUE (source_system, request_id)` replay & `409` conflict, 1,000-row chunked inserts, O(log N) keyset due-chunk & stale-lease reclaim queries, `DeliveryExecutionRequest` JSON-array + `JsonDict` audit wrapper persistence, and `SqlAlchemyGenericEntityStore` listing (`connection_scoped=False`).
5. **Layer 5 (Live Local `kind` K8s E2E):**
   - Seeded ZONOS connection (`category=HES`, `protocol=REST`) + `MeterAsset` (`Asia/Kolkata`) + `MeterHesBinding` + destination Kafka connection (`category=MDM`, `protocol=KAFKA`, targeting Redpanda topic `BILLING_PROFILE`).
   - Submit bulk request mixing 6 deterministic ZONOS chaos devices (`OK`, `FAIL_ONCE_THEN_OK`, `NO_DATA`, `PARTIAL_DATA`, `DEVICE_NOT_FOUND`, `EXPIRED`) and assert: `requested_devices == terminal_kafka_messages_received`, exact `deviceId` Kafka message key, zero duplicates, Bronze WORM objects present in RustFS, and correlated traces visible in OpenObserve.

---

## 9. Policy Defaults Requiring Confirmation

| # | Decision | Proposed Default | Policy Configurable (`energy.profile_read`) |
|---|---|---|---|
| 1 | **Authentication / AuthZ** | Layer-1 OIDC JWT + Local PDP (`PlatformCapability.OPS_OPERATOR`, fail-closed `401`/`403`/`503`) | Platform AuthZ |
| 2 | **Timezone** | `Asia/Kolkata` (overridden by `MeterAsset.iana_timezone` when present) | Yes |
| 3 | **Date Window** | Start-inclusive, end-exclusive `[startDate, endDate)` | Domain invariant |
| 4 | **Retry Defaults & Timeout** | Default interval `15 mins`, max retry count `20`, per-attempt timeout `30s` | Yes |
| 5 | **Max Devices per Request** | `10,000` devices (`413 PayloadTooLargeError` above cap) | Yes |
| 6 | **Vendor Diagnostic Register (`255.255.255.255.255.255`)** | Flagged via `obis_code_definitions.is_diagnostic_sentinel = true`; excluded from outbound `BILLING_PROFILE` values by default (preserved in Bronze WORM) | Yes (`include_vendor_diagnostic_registers` + OBIS UI) |
| 7 | **`PROFILE_COMMAND_STATUS` Topic** | Implemented and gated by policy toggle (`publish_status_topic`) | Yes |
