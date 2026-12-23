# Billing Profile — HESDB Read

**Profile:** `BILLING_PROFILE`  
**Profile OBIS:** `1.0.98.1.0.255`  
**Kafka topic:** `BILLING_PROFILE`  
**Command destination:** `HESDB`

## 1. Purpose and behaviour

Billing captures stored in HESDB within the requested date window. Each `profileData` item represents one billing cycle. Maximum-demand capture times may differ from the billing timestamp.

Each device entry is an independent device command with its own `trackingId` and execution lifecycle. The REST response acknowledges acceptance only. Profile data and execution outcomes are delivered asynchronously to the profile-specific Kafka topic.

## 2. Endpoint and transport

| Attribute | Contract |
|---|---|
| Method | `POST` |
| Endpoint | `https://hesapi.integrena.com/api/v1/cmd/bulk/profile/async` |
| Content-Type | `application/json` |
| Authentication | To be finalised |
| Accepted response | `202 Accepted` |
| Validation rejection | `400 Bad Request` |
| Kafka topic | `BILLING_PROFILE` |
| Kafka message key | `deviceId` |
| Message encoding | UTF-8 JSON array |

## 3. Request contract

| Field | Type | Required | Meaning / rule |
|---|---|---:|---|
| `requestId` | String | Yes | Unique bulk request identifier; used for idempotency. |
| `requestTimestamp` | Date-time | Yes | Time the source created the request. |
| `sourceSystem` | String | Yes | Requesting system, e.g. `MDMS`. |
| `keyReference` | String | No (proposed) | Caller reference such as `SOA` or `OSB`; no fixed enum. |
| `profileType` | String | Yes | Fixed value `PROFILES`. |
| `profileName` | Enum | Yes | Fixed value `BILLING_PROFILE`. |
| `commandTo` | Enum | Yes | Fixed value `HESDB`. |
| `priority` | Enum | No | `LOW`, `NORMAL`, `HIGH`, `CRITICAL`; proposed default `NORMAL`. |
| `retryIntervalconfig` | Enum | No | `secs`, `mins`, `hours`; proposed default `mins`. |
| `retryInterval` | Integer | No | Positive retry interval; proposed default 15. |
| `retryCount` | String | No | Non-negative whole-number string; additional retries. |
| `expiryTimestamp` | Date-time | No | Optional hard execution deadline. |
| `startDate` | Date-time | Yes | Both `startDate` and `endDate` are required. `startDate` must be earlier than `endDate`. |
| `endDate` | Date-time | Yes | Both `startDate` and `endDate` are required. `startDate` must be earlier than `endDate`. |
| `devices` | Array | Yes | At least one target device. |
| `devices[].deviceId` | String | Yes | Meter identifier registered in HES. |
| `devices[].trackingId` | String | Yes | Unique device-command correlation ID within request. |

### 3.1 Date-window rules

Both `startDate` and `endDate` are required. `startDate` must be earlier than `endDate`.

The proposed date range is start-inclusive and end-exclusive: `[startDate, endDate)`. All timestamps use `YYYY-MM-DDTHH:mm:ss` without offset. The project-wide timezone is proposed as `Asia/Kolkata` and must be confirmed.

### 3.2 Example request


> **Example status:** The source says this profile supports HESDB but does not provide a dedicated HESDB example. The payload below is illustrative, assembled from the common contract and the documented profile shape. Confirm register mappings, HESDB capture semantics and values with HES before treating it as normative.

```json
{
  "requestId": "REQ-20261223-000001",
  "requestTimestamp": "2026-12-23T10:00:00",
  "sourceSystem": "MDMS",
  "keyReference": "SOA",
  "profileType": "PROFILES",
  "profileName": "BILLING_PROFILE",
  "commandTo": "HESDB",
  "priority": "NORMAL",
  "retryIntervalconfig": "mins",
  "retryInterval": 15,
  "retryCount": "5",
  "expiryTimestamp": "2026-12-24T10:00:00",
  "startDate": "2026-10-15T00:00:00",
  "endDate": "2026-10-25T00:00:00",
  "devices": [
    {
      "deviceId": "MTR000001",
      "trackingId": "BILLING-a7e7-001"
    }
  ]
}
```

## 4. Synchronous REST response

The synchronous response confirms submission, not successful data retrieval.

### 4.1 Accepted request

**HTTP status:** `202 Accepted`

```json
{
  "requestId": "REQ-20261223-000001",
  "result": true,
  "data": [
    {
      "profileName": [
        "BILLING_PROFILE"
      ],
      "commandTriggered": "Bulk"
    }
  ],
  "message": "Your command has been successfully submitted and is being processed.",
  "timestamp": "2026-12-23T10:00:01"
}
```

HES has accepted the command for asynchronous processing. This does not confirm that the requested read succeeded. Correlate the later Kafka result using `requestId`, `trackingId` and `deviceId`.

### 4.2 Rejected request

**HTTP status:** `400 Bad Request`

```json
{
  "requestId": "REQ-20261223-000001",
  "result": false,
  "data": [],
  "message": "Request validation failed.",
  "error": {
    "code": "INVALID_PROFILE_NAME",
    "description": "The requested profile name is not supported."
  },
  "timestamp": "2026-12-23T10:00:01"
}
```

The request was rejected during synchronous validation. No device command should execute for a rejected submission.

### 4.3 Other HTTP status codes

| Status | Meaning |
|---|---|
| `202` | Accepted for asynchronous execution. |
| `400` | Invalid payload or unsupported profile. |
| `401` / `403` | Authentication or authorisation failure. |
| `409` | Duplicate `requestId` with conflicting payload. |
| `429` | Request limit exceeded. |
| `500` / `503` | Internal error or HES service unavailable. |

**Idempotency:** Validate the request envelope and all entries before persisting commands. Return `202` only after durable acceptance. A replay with the same `requestId` and equivalent payload should return the original acknowledgement without duplicate execution.

## 5. Asynchronous Kafka response

HES publishes the device-level result to `BILLING_PROFILE`. The message is a UTF-8 JSON array. Each element is a device-level batch object containing nested captures or an empty `profileData` array for failure/no-data.

### 5.1 Successful read

**Status:** `SUCCESS`

```json
[
  {
    "requestId": "REQ-20261223-000001",
    "trackingId": "BILLING-a7e7-001",
    "deviceId": "MTR000001",
    "profile": "BILLING_PROFILE",
    "profileObis": "1.0.98.1.0.255",
    "responseFrom": "HESDB",
    "status": "SUCCESS",
    "hesDateTime": "2026-12-23T10:05:49",
    "profileData": [
      {
        "meterDateTime": "2026-10-01T00:00:00",
        "values": [
          {
            "unit": "kWh",
            "capturedDateTime": "2026-10-01T00:00:00",
            "value": 1400.55,
            "register": "1.0.1.8.0.255"
          },
          {
            "unit": "kVAh",
            "capturedDateTime": "2026-10-01T00:00:00",
            "value": 1540.25,
            "register": "1.0.9.8.0.255"
          },
          {
            "unit": "kW",
            "capturedDateTime": "2026-09-18T14:30:00",
            "value": 4.95,
            "register": "1.0.1.6.0.255"
          },
          {
            "unit": "kVA",
            "capturedDateTime": "2026-09-18T14:30:00",
            "value": 5.35,
            "register": "1.0.9.6.0.255"
          }
        ]
      },
      {
        "meterDateTime": "2026-11-01T00:00:00",
        "values": [
          {
            "unit": "kWh",
            "capturedDateTime": "2026-11-01T00:00:00",
            "value": 1500.75,
            "register": "1.0.1.8.0.255"
          },
          {
            "unit": "kVAh",
            "capturedDateTime": "2026-11-01T00:00:00",
            "value": 1650.45,
            "register": "1.0.9.8.0.255"
          },
          {
            "unit": "kW",
            "capturedDateTime": "2026-10-18T14:30:00",
            "value": 5.25,
            "register": "1.0.1.6.0.255"
          },
          {
            "unit": "kVA",
            "capturedDateTime": "2026-10-18T14:30:00",
            "value": 5.65,
            "register": "1.0.9.6.0.255"
          }
        ]
      }
    ]
  }
]
```

`responseFrom` identifies the source. `profileData` may contain one or multiple captures. Each capture contains `meterDateTime` and register `values`. A batch-level `SUCCESS` does not necessarily mean the command is complete.

### 5.2 Failed or expired read

**Status:** `EXPIRED`

```json
[
  {
    "requestId": "REQ-20261223-000001",
    "trackingId": "BILLING-a7e7-001",
    "deviceId": "MTR000001",
    "profile": "BILLING_PROFILE",
    "profileObis": "1.0.98.1.0.255",
    "responseFrom": "HESDB",
    "status": "EXPIRED",
    "hesDateTime": "2026-12-23T10:05:49",
    "profileData": [],
    "error": {
      "code": "DATA_NOT_AVAILABLE",
      "message": "Requested profile data was not available in HESDB before command expiry."
    }
  }
]
```

Publish a terminal device-level outcome even when no data was retrieved. `profileData` is empty. `error.code` is machine-readable and `error.message` is human-readable. The error shown is illustrative; the actual code must reflect the terminal cause.

### 5.3 Asynchronous response fields

| Field | Required | Description |
|---|---:|---|
| `requestId` | Yes | Echo bulk request identifier. |
| `trackingId` | Yes | Echo device-command identifier. |
| `deviceId` | Yes | Echo requested device identifier. |
| `profile` | Yes | Requested profile name. |
| `profileObis` | Yes | Profile OBIS shown above. |
| `responseFrom` | Yes | `Meter` or `HESDB`; actual source, or intended source on failure. |
| `status` | Yes | `SUCCESS`, `PARTIAL_SUCCESS`, `FAILED`, `EXPIRED` or `NO_DATA`. |
| `hesDateTime` | Yes | HES timestamp for published batch or failure. |
| `profileData` | Yes | Nested captures; `[]` if no data. |
| `profileData[].meterDateTime` | Yes when capture exists | Capture timestamp. |
| `profileData[].values` | Yes when capture exists | Register readings. |
| `values[].unit` | Yes | Measurement unit; `1` means dimensionless. |
| `values[].capturedDateTime` | Yes | Individual register capture time. |
| `values[].value` | Yes | Number, string, Boolean or null, as supplied. |
| `values[].register` | Yes | Register OBIS in dotted notation. |
| `error` | Conditional | Required for failed, expired or partial outcomes. |
| `error.code` | Conditional | Machine-readable failure code. |
| `error.message` | Conditional | Human-readable failure detail. |

## 6. Execution, retry and expiry

Retry limits apply independently to each device command. The first execution is the initial attempt; `retryCount` counts only additional attempts after retryable failure.

| `retryCount` | `expiryTimestamp` | Execution policy |
|---|---|---|
| `"5"` supplied | Supplied | Initial attempt plus up to five retries; stop at count exhaustion or expiry, whichever occurs first. |
| `"5"` supplied | Omitted | Initial attempt plus up to five retries; no request-level expiry. |
| Omitted | Supplied | No count limit; retry at configured interval until expiry. |
| Omitted | Omitted | Effective count `"0"`; initial attempt only. |
| `"0"` supplied | Either | Initial attempt only; supplied deadline still applies. |

1. Accept only non-negative whole-number strings for `retryCount`, e.g. `"0"`, `"1"`, `"2"`, `"5"`. Reject negative, fractional, non-numeric or null values. Omission differs from explicit zero.
2. If `retryCount` is omitted and expiry is supplied, do not inject default zero; use time-based retries.
3. Wait `retryInterval` before retrying a retryable failure. Proposed default is 15 minutes when omitted.
4. Do not retry after success or terminal non-retryable failure.
5. If count is exhausted first, terminate as `FAILED`.
6. If expiry arrives first, terminate as `EXPIRED`, cancel pending retries and stop/cancel the active task; suppress stale results from that expired command.
7. Every attempt must have a bounded execution timeout; the value is not specified and must be agreed.
8. An expiry-based active attempt cannot extend beyond the hard deadline.

## 7. Status semantics

| Status | Meaning |
|---|---|
| `SUCCESS` | Published batch contains successfully retrieved captures; not necessarily command completion. |
| `PARTIAL_SUCCESS` | Only part of requested data was retrieved; include an error explaining the incomplete outcome. |
| `FAILED` | Terminal non-retryable failure or retry count exhausted before expiry. |
| `EXPIRED` | Execution deadline reached before completion; terminate task. |
| `NO_DATA` | Read completed with no capture; `profileData` is empty. |

## 8. Error codes

| Code | Description |
|---|---|
| `DEVICE_NOT_FOUND` | Meter not registered in HES. |
| `METER_NOT_REACHABLE` | Unable to communicate with meter. |
| `METER_RESPONSE_TIMEOUT` | No meter response within execution timeout. |
| `PROFILE_NOT_SUPPORTED` | Profile not supported by target meter. |
| `AUTHENTICATION_FAILED` | Meter authentication failure. |
| `COMMUNICATION_FAILURE` | Other meter communication failure. |
| `DATA_NOT_AVAILABLE` | Requested profile data is unavailable. |
| `COMMAND_EXPIRED` | Command validity period exceeded. |
| `PARTIAL_DATA_AVAILABLE` | Only part of requested data was available. |
| `INTERNAL_ERROR` | Unexpected HES execution error. |

## 9. Source selection and fallback

This use case explicitly targets `HESDB`. Meter reads require meter communication; HESDB reads retrieve stored data without contacting the meter. Do not switch to the other source unless fallback is explicitly defined and approved. Retry only recoverable failures within count and expiry limits.

## 10. Kafka delivery and consumer responsibilities

| Setting | Contract |
|---|---|
| Topic | `BILLING_PROFILE` |
| Message key | `deviceId` |
| Message scope | One `deviceId` and `trackingId` per message; multiple captures may be nested in `profileData`. |
| Delivery semantics | At least once; consumer must deduplicate. |
| Partitioning | Maintain device-level ordering within each profile topic. |
| Producer / consumers | HES / MDMS and authorised applications. |

Proposed deduplication key:

`requestId + trackingId + deviceId + profileObis + profileData[].meterDateTime`

## 11. Command completion

Bulk submissions create independent device commands. A batch-level `SUCCESS` is not necessarily a terminal completion event. A separate `PROFILE_COMMAND_STATUS` topic is proposed so HES can publish command completion after data batches have been acknowledged by Kafka. This topic remains pending approval.

The proposed completion event includes `requestId`, `trackingId`, `deviceId`, `profile`, `profileObis`, `status`, `responseFrom`, `startDate`, `endDate`, `totalRecords`, `publishedRecords`, `executionStartTimestamp`, `executionEndTimestamp`, `retryCount` (actual retries executed, not requested retry limit) and `error`.

## 12. OBIS and data validation

Profile and register OBIS values must use dotted notation `A.B.C.D.E.F`. Hyphen, colon and asterisk notation is not accepted. Validate six decimal groups separated by dots, each between 0 and 255. HES normalises identifiers before publishing. Profile name and `profileObis` must match the mapping above.

Register lists, units and capture semantics must be confirmed for supported meter types.

## 13. Implementation checklist

- [ ] Validate endpoint, authentication and content type.
- [ ] Validate `profileType`, `profileName`, `commandTo` and profile OBIS mapping.
- [ ] Validate date fields for this profile/source combination.
- [ ] Validate device IDs and unique tracking IDs.
- [ ] Validate retry configuration and expiry.
- [ ] Persist accepted commands durably before returning `202`.
- [ ] Implement idempotent replay handling for `requestId`.
- [ ] Execute only against `HESDB`.
- [ ] Publish success, partial, no-data and terminal failure outcomes to the correct topic.
- [ ] Echo correlation identifiers unchanged.
- [ ] Ensure at-least-once Kafka delivery and consumer deduplication.
- [ ] Confirm terminal command completion mechanism.
- [ ] Confirm pending project decisions before production sign-off.

## 14. Decisions requiring confirmation

1. Authentication mechanism and authorisation model.
2. Project-wide timezone (proposed `Asia/Kolkata`).
3. Per-attempt execution timeout.
4. Retry defaults, maximum retry count and allowed interval limits.
5. `keyReference` optionality.
6. Maximum devices per bulk request and Kafka message size/record limits.
7. Kafka retention and replay policy.
8. Supported meter types, register OBIS mappings, units and capture semantics.
9. Approval and exact contract for `PROFILE_COMMAND_STATUS`.
10. HESDB profile availability, retention and date-window behaviour.
