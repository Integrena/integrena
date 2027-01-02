# OBIS Code Catalog — Master Data, Admin CRUD & Plain-English UI Design

> **Scope:** Database-backed, human-readable OBIS register catalog (`obis_code_definitions`) for Energy AMI operations, with Admin CRUD + bulk import APIs, Operations Cockpit UI rendering, and zero-overhead TTL-cached runtime resolution.
>
> **IP & Licensing Principle:** DLMS UA Blue Book / IEC 62056-6-1 specifications are copyrighted and are **never** copied verbatim. Integrena ships standard OBIS numeric identifiers (`A-B:C.D.E*F` / `A.B.C.D.E.F`) paired with **original, plain-English descriptions authored by Integrena**, plus Admin UI/CSV import for utility-specific or regional companion packs (e.g., BIS IS 15959, DSMR, ZONOS, Landis+Gyr, Itron, Siemens).

---

## 1. 3-Tier OBIS Resolution Architecture

```mermaid
flowchart LR
    Admin["Utility Admin / Operator"] -->|"GET (OPS_VIEWER)<br/>POST/PUT/import (OPS_OPERATOR)<br/>DELETE (OPS_REPLAY_ADMIN)"| Api["energy.data.obis_catalog.endpoints<br/>(Local PDP + NERC CIP Audit)"]
    Api -->|"Result[T, DomainError]"| PG[("PostgreSQL 16<br/>obis_code_definitions")]
    PG -.->|"Declarative EntityTableSpec<br/>(connection_scoped=False)"| Explorer["Operations Cockpit Data Explorer<br/>(Layer-1 PlatformEntityCatalogService)"]
    PG -->|"In-process TTL Cache (60s)<br/>+ immediate local write invalidation"| Cache["ObisCatalogProviderPort<br/>(Zero per-reading DB queries)"]
    Seed["Tier 1: Built-In Electric AMI Seed<br/>(~120 core OBIS codes)"] --> Cache
    Decoder["Tier 2: Structural A.B.C.D.E.F Decoder<br/>(Pure fallback plain-English hint)"] --> Cache
    Cache -->|"Lookup by canonical or dotted OBIS"| Runtime["Mappers, Profile Reads, Quarantine & UI Tooltips"]
```

1. **Tier 1 — Built-In Electric AMI Seed (~120 core codes, idempotent migration/seed):**
   - Standard electricity smart-meter codes (Instantaneous Voltage/Current/Power/PF/Frequency, Daily/Delta Load Profiles, Billing + TOU Tariffs 1–8 + Max Demand, Reactive Q1–Q4, Power-on duration, Profile OBIS identifiers `1.0.94.91.0.255`, `1.0.99.2.0.255`, `1.0.99.1.0.255`, `1.0.98.1.0.255`, and diagnostic sentinels).
   - Every row includes a jargon-free `display_name` and `plain_english_description` written for non-energy support engineers.
2. **Tier 2 — Structural `A.B.C.D.E.F` Decoder (Pure Fallback):**
   - Compositional fallback parser (`A`=Medium `1=Electricity`, `B`=Channel, `C`=Physical Quantity, `D`=Calculation `8=Cumulative / 6=Max Demand / 7=Instantaneous / 29=Interval Delta`, `E`=Tariff Tier `0..8`, `F`=Billing Period) providing an automatic plain-English hint for newly encountered codes until an admin registers them.
3. **Tier 3 — Admin CRUD & Bulk CSV/JSON Import (Platform Capabilities):**
   - Utility operators/admins can add, edit, disable, or bulk-import vendor/regional OBIS definitions directly from the Operations Cockpit UI with live dual-format preview (`1-0:1.8.0*255` ↔ `1.0.1.8.0.255`) and mandatory NERC CIP audit logging.

### Multi-Replica Cache Consistency Guarantee
- `ObisCatalogProviderPort` uses a per-process **60-second TTL cache** backed by PostgreSQL `obis_code_definitions` (zero per-reading DB queries on hot paths).
- Writes (`POST`, `PUT`, `DELETE`, `POST /import`) immediately invalidate the handling API pod's local cache; peer API replicas and worker pods converge automatically within the bounded **60-second TTL** (no cross-pod invalidation bus required).

---

## 2. Database Schema & Migration (`0002_energy_obis_catalog.py`)

- **Alembic Revision:** `revision = "energy_0002"`, `down_revision = "energy_0001"`, `branch_labels = None`.
- **Dedicated Cell Purity:** Zero `tenant_id` column (100% physical tenant isolation in dedicated cells).

```mermaid
erDiagram
    obis_code_definitions {
        varchar id PK "ig_obis_..."
        varchar obis_code_canonical "1-0:1.8.0*255 (UK1 part 1)"
        varchar obis_code_dotted "1.0.1.8.0.255 (indexed)"
        varchar vendor_scope "nullable: NULL=standard, else zonos|landis_gyr|itron|siemens (UK1 part 2)"
        varchar display_name "Total Electricity Imported"
        text plain_english_description "Non-technical human explanation"
        varchar category "ENERGY|DEMAND|POWER_QUALITY|PROFILE|DIAGNOSTIC|EVENT"
        varchar reading_kind "ACTIVE_ENERGY_IMPORT|MAX_DEMAND_ACTIVE|..."
        varchar unit "kWh|kVAh|kW|kVA|kvarh|V|A|Hz|min|1"
        varchar unit_label "Kilowatt-hours (Energy)"
        integer tariff_tier "0=Total, 1..8=TOU"
        jsonb applicable_profiles "['BILLING_PROFILE','DAILY_LOAD_PROFILE']"
        boolean is_diagnostic_sentinel "true for 255.255.255.255.255.255"
        boolean is_builtin "true for seeded defaults"
        boolean is_active "soft-disable flag"
        varchar created_by
        varchar updated_by
        timestamptz created_at_utc
        timestamptz updated_at_utc
    }
```

- **PostgreSQL 16 Uniqueness Constraint:** `UNIQUE NULLS NOT DISTINCT (obis_code_canonical, vendor_scope)` (`UniqueConstraint("obis_code_canonical", "vendor_scope", name="uq_obis_code_scope", postgresql_nulls_not_distinct=True)`). This enforces at most one universal (`vendor_scope IS NULL`) definition plus optional vendor-specific overrides (e.g., `vendor_scope = 'zonos'`) with clean idempotent seeding via `INSERT ... ON CONFLICT (obis_code_canonical, vendor_scope) DO NOTHING`.
- **Validation Invariants (`ObisCode.parse`):** Accepts either dash-colon (`1-0:1.8.0*255`) or dotted (`1.0.1.8.0.255`), validates all 6 decimal octets are integers `0..255`, and auto-derives both `obis_code_canonical` and `obis_code_dotted`.

---

## 3. Examples of Plain-English Operator Presentation

| Dotted OBIS | Dash-Colon OBIS | Display Name (UI) | Plain-English Description (For Non-Energy Operators) | Unit | Diagnostic Sentinel? |
|---|---|---|---|---|---|
| `1.0.1.8.0.255` | `1-0:1.8.0*255` | Total Electricity Imported | Total electricity delivered from the grid to the meter since installation, used to calculate the monthly bill. | `kWh` | No |
| `1.0.1.8.1.255` | `1-0:1.8.1*255` | Electricity Imported (Tariff 1) | Electricity consumed during Time-of-Use tariff slab 1 (e.g., peak or daytime pricing band). | `kWh` | No |
| `1.0.9.8.0.255` | `1-0:9.8.0*255` | Total Apparent Energy | Combined active and reactive electricity drawn from the grid, used for commercial and industrial billing. | `kVAh` | No |
| `1.0.1.6.0.255` | `1-0:1.6.0*255` | Peak Power Demand (Active) | Highest average power draw recorded during the billing cycle; its capture timestamp marks when the peak occurred. | `kW` | No |
| `1.0.13.0.0.255` | `1-0:13.0.0*255` | Average Power Factor | Efficiency ratio (0 to 1) showing how effectively supplied electricity is converted into useful work. | `1` | No |
| `0.0.94.91.13.255` | `0-0:94.91.13*255` | Cumulative Power-On Duration | Total minutes the smart meter has been powered on and operational. | `min` | No |
| `255.255.255.255.255.255` | `255-255:255.255.255*255` | Vendor Diagnostic Sentinel | Placeholder register emitted by some HES platforms for internal diagnostics; excluded from billing outputs by default. | `1` | **Yes** |

---

## 4. API, AuthZ & Operations Cockpit UI Integration

### 4.1 First-Class Error, Capability & Audit Contract (`data/obis_catalog/`)
All endpoints reuse existing `core/platform/authz` `PlatformCapability` values (zero Root-1 changes), return `Result[T, DomainError]` internally, and fail closed (`503`) on unwired AuthZ or Audit stores:

| Endpoint | Required `PlatformCapability` | `EnergyAuditAction` | Behavior & Typed Errors |
|---|---|---|---|
| `GET /api/v1/obis-codes` | `OPS_VIEWER` | — | Paginated search (`limit <= 200`) by dotted/canonical OBIS, `display_name`, `category`, `vendor_scope`, or `applicable_profile` |
| `POST /api/v1/obis-codes` | `OPS_OPERATOR` | `OBIS_CODE_CREATE` | Validates OBIS octets (`ValidationError`), rejects duplicate `(obis_code_canonical, vendor_scope)` (`409 ConflictError`), persists `OperatorAuditEntry` with mandatory `reason` (`min_length=5`), invalidates local TTL cache |
| `PUT /api/v1/obis-codes/{id}` | `OPS_OPERATOR` | `OBIS_CODE_UPDATE` | Partial update using `model_fields_set` + `seedwork.UNSET`, `404 NotFoundError` on missing ID, audited, invalidates local TTL cache |
| `DELETE /api/v1/obis-codes/{id}` | `OPS_REPLAY_ADMIN` | `OBIS_CODE_DELETE` | Deletes custom entries (built-in entries reject hard delete with `409 ConflictError` guiding admin to set `is_active = false`), TOCTOU check, audited, invalidates local TTL cache |
| `POST /api/v1/obis-codes/import` | `OPS_OPERATOR` | `OBIS_CODE_IMPORT` | Bounded CSV/JSON bulk upsert (`<= 1,000` rows/request, `dry_run` preview supported, atomic validation), audited |

### 4.2 Typed Enum & Manifest Registrations
- `EnergyIdPrefix.OBIS_CODE = "ig_obis"` (`solutions/energy/src/energy/domain/models/ids.py`)
- `EnergyAuditAction.OBIS_CODE_{CREATE,UPDATE,DELETE,IMPORT}` (`solutions/energy/src/energy/domain/models/audit.py`)
- `EnergyEntity.OBIS_CODE` (`.explorer_key == "obis_codes"`, `solutions/energy/src/energy/domain/models/entities.py`)
- `EnergyApiState.obis_catalog_repo` (`solutions/energy/src/energy/data/api_state.py`)
- `OBIS_CODES_SPEC` registered on `ENERGY_ENTITY_TABLE_SPECS` with **`connection_scoped=False`**, `pii_protected=False`, `table_name="obis_code_definitions"`, and `applicable_profiles` exposed via `extra_serialized_fields` (serialized cleanly by `runtime.entity_specs.to_json_scalar`, keeping table columns strictly within supported `ColumnDataType` values).

### 4.3 Operations Cockpit UI (`core/services/web`)
- **Data Explorer Integration (Zero Custom Explorer SQL):** `OBIS_CODES_SPEC` automatically surfaces the searchable catalog through Layer-1 `PlatformEntityCatalogService`.
- **Admin Management Drawer:** Plain-English form (`OBIS Code` accepting either format with live dual preview, `Display Name`, `Plain-English Explanation`, `Category`, `Unit`, `Vendor Scope`, `Applicable Profiles` checkboxes, `Diagnostic Sentinel` toggle, and `Audit Reason`).
- **Contextual Tooltips Everywhere:** Profile Reads, Quarantine Workbench, and Interval Readings render `display_name (obis_code_dotted)` with hover/click plain-English explanations from the catalog.

---

## 5. 3-Root Option A Module Layout & Acyclic Dependency DAG

```mermaid
flowchart LR
    DOM["energy.domain<br/>(models/obis.py, rules/obis_decoder.py,<br/>entity_specs_obis.py)"] --> SW["seedwork"] & RT["runtime.entity_specs"]
    DAT["energy.data<br/>(tables/_obis.py, repositories/obis_catalog_repository.py,<br/>migrations/0002_energy_obis_catalog.py)"] --> SW & DB["database"] & DOM
    CAT["energy.data.obis_catalog<br/>(__init__.py, _payloads.py, commands.py, import_commands.py, queries.py, endpoints.py)"] --> SW & AUD["audit"] & RT & DOM & DAT
    MAN["energy.manifest"] --> RT & DOM & CAT
```

| Layer | Module Path | Target LOC | Responsibility |
|---|---|---:|---|
| **Domain** | `solutions/energy/src/energy/domain/models/obis.py` | ~260 | `ObisCode.parse()` (dash-colon + dotted), `.dotted`, `ObisCodeDefinition`, `ObisCategory(StrEnum)`, `ObisCatalogProviderPort`, Tier-1 ~120-code built-in seed catalog |
| **Domain** | `solutions/energy/src/energy/domain/rules/obis_decoder.py` | ~140 | Pure Tier-2 structural `A.B.C.D.E.F` fallback decoder generating plain-English hints for unregistered codes |
| **Domain** | `solutions/energy/src/energy/domain/entity_specs_obis.py` | ~90 | Declarative `OBIS_CODES_SPEC` (`connection_scoped=False`, `applicable_profiles` in `extra_serialized_fields`) |
| **Data** | `solutions/energy/src/energy/data/tables/_obis.py` | ~110 | SQLAlchemy 2.0 ORM table `obis_code_definitions` with `postgresql_nulls_not_distinct=True` |
| **Data** | `solutions/energy/src/energy/data/repositories/obis_catalog_repository.py` | ~260 | PG16 CRUD + idempotent seed + bulk import + 60s TTL-cached `ObisCatalogProviderPort` implementation |
| **Data** | `solutions/energy/src/energy/data/migrations/0002_energy_obis_catalog.py` | ~140 | Alembic migration (`revision="energy_0002"`, `down_revision="energy_0001"`) + Tier-1 seed |
| **Data (Catalog CRUD & Endpoints)** | `solutions/energy/src/energy/data/obis_catalog/{__init__.py,_payloads.py,commands.py,import_commands.py,queries.py,endpoints.py}` | ~180–350 each | 0-byte `__init__.py`; audited CRUD/import commands (`seedwork.UNSET`), paginated queries, FastAPI-free declarative HTTP handlers |

---

## 6. 5-Layer Verification Plan

1. **L1 Pure Unit (`>= 90%` domain):** `ObisCode.parse()` for dash-colon and dotted formats, octet range `0..255` rejection, Tier-2 structural `A.B.C.D.E.F` fallback descriptions, sentinel classification (`255.255.255.255.255.255`), and `seedwork.UNSET` partial update semantics.
2. **L2 HTTP & AuthZ Contract:** `GET`/`POST`/`PUT`/`DELETE`/`POST /import` fail-closed `401`/`403`/`503`, `409` on duplicate `(obis_code_canonical, vendor_scope)` and on built-in hard delete, `OperatorAuditEntry` persistence with mandatory reason.
3. **L3 Cache Behavior:** Deterministic clock-injected TTL expiry (60s), immediate local invalidation on write, vendor override precedence (`vendor_scope='zonos'` over `vendor_scope IS NULL`), and Tier-2 fallback on cache miss.
4. **L4 PG16 `SAVEPOINT` Integration:** `UNIQUE NULLS NOT DISTINCT` enforcement for `NULL` vs. vendor-scoped rows, idempotent `ON CONFLICT DO NOTHING` seed, `SqlAlchemyGenericEntityStore` listing for Data Explorer (`connection_scoped=False`).
5. **L5 Operations Cockpit UI (`Vitest`):** Dual-format live OBIS preview, plain-English drawer validation, built-in soft-disable protection, and contextual OBIS tooltip rendering.
