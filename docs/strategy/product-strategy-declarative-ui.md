# Product Strategy: Declarative DataOps UI & Multi-Sector Roadmap

> **Status:** Strategic Architecture Reference  
> **Scope:** Target declarative DataOps model (HighByte-style), live codebase readiness audit, architectural strengths for enterprise utility integration, and multi-sector expansion roadmap.  
> **Grounded In:** Live repository inspection of `integrena` (`development` at `77e6a5d`).

---

## Executive Summary

1. **Follow the 3-tier product delivery model:**
   - **~80%** self-serve declarative Configuration UI + certified parameterized Temporal workflow templates.
   - **~20%** Git-reviewed Python in customer overlay repositories (`utility-<customer>`) for bespoke sagas, regulatory rules, and custom protocols.
2. **Adopt the declarative DataOps pattern natively** (modeled after HighByte Intelligence Hub: **Connections → Canonical Models → Declarative Mappings/Templates → Linear Pipelines**) built directly on top of Integrena's existing Polars, Kafka, and Temporal engines.
3. **Current codebase readiness is ~70%.** Our existing Layer-1 platform, orchestration, data quality, security, and React 19 UI carry straight forward as we add the declarative mapping spec, safe allowlisted transform engine, versioned pipeline lifecycle, sample-payload dry-run API, and mapping matrix UI.
4. **Lead with enterprise utility differentiation:** Temporal durability, Polars/PyArrow/Iceberg/ClickHouse columnar math, Kafka outage-burst bulkheads, Two-Phase Delivery Ledger, Byte-Range raw inspection, 4-Stage Surgical Replay + Preview Diff, IEC 61968-9/OBIS/MultiSpeak domain depth, and zero-trust deployment flexibility.
5. **Expand into adjacent sectors on a single universal platform** leveraging the 25 industry-agnostic Layer-1 packages under `core/platform/*`, horizontal connectors under `core/connectors/`, and pluggable vertical packs under `solutions/<sector>/`.

---

## 1. Target Operating Model: The 3-Tier Hybrid

| Tier | Share | What Lives Here | How It Runs |
| :--- | :--- | :--- | :--- |
| **1. Declarative Config UI** | **~80%** | Connections & Auth, Entity Discovery, Sync Schedules, Field/OBIS/Quality Mappings, Alert Routes, Eligibility Policies, Replay + Preview Diff | Schema-validated JSON specs stored with versioning & audit history |
| **2. Certified Workflow Templates** | Repeatable core flows | `MdmHesExtract`, `OutageEscalation`, `RemoteDisconnect`, `ConnectionEntitySync`, `Replay` | Parameterized Temporal workflows configured via typed UI forms |
| **3. Customer Overlay Code (`utility-<customer>`)** | **~20%** | Multi-hour bespoke sagas, safety interlocks, regulatory settlement rules, proprietary protocols | Strongly typed, Git-reviewed Python (`mypy`, `ruff`, `tach`) consuming simple platform facades such as `await notify(...)` |

### Stage-by-Stage Delivery Plan

| Stage | Focus |
| :--- | :--- |
| **Now (0–10 utilities)** | Deliver certified connectors, form-driven declarative mapping/policy/schedule UI, and deep Operations Cockpit visibility (lineage, quarantine, replay, preview diff). |
| **Scale (10+ utilities)** | Add a **constrained declarative Pipeline Studio** supporting linear stages and bounded condition rules, exporting versioned JSON/YAML specs executed directly by Polars + Kafka + Temporal. |

### Three Architectural Guardrails to Maintain Today
1. **Keep mapping rules data-driven:** Express field aliases, OBIS/unit conversions, quality maps, and thresholds as serializable, schema-validated specs.
2. **Keep pipeline stages composable and dry-runnable:** Preserve clean Bronze → Silver → Target stage boundaries and Preview Diff semantics.
3. **Keep studio specs declarative and Git-auditable:** Version and promote configuration bundles across Dev → Staging → Prod as JSON/YAML artifacts suitable for air-gapped Utility Cells.

---

## 2. Target Declarative DataOps Architecture (HighByte Pattern)

Integrena's future self-serve authoring experience follows four declarative building blocks:

1. **Connections:** Authenticated endpoints (OAuth2, mTLS, SASL, SFTP, REST, Kafka, Webhooks) with SSRF pinning, health probes, and automated entity discovery.
2. **Canonical Models:** Standard, schema-enforced domain entities (starting with IEC 61968-9 / OBIS / MultiSpeak energy models) paired with immutable Arrow schemas and `ObisMappingRegistry`.
3. **Mappings & Templates:** Serializable `FieldMappingSpec` definitions transforming discovered source payloads into canonical models using an allowlisted, pure transform library (`trim`, `upper`, `lower`, `coalesce`, `scale`, `map_enum`, `parse_iso_ts`, `concat`).
4. **Linear Pipelines:** Constrained, versioned DAG definitions (`Source → Mapping → Filter/Route → Target`) with a **Draft → Validate → Publish → Rollback** lifecycle, compiled straight onto our existing Polars, Kafka, and Temporal execution engines.

---

## 3. Codebase Readiness Audit (~70% Ready)

### Existing Foundation Already in Place

| Declarative Pillar | Existing Primitive in `integrena` | Status |
| :--- | :--- | :--- |
| **Connections & Auth** | `core/platform/connections`, `ConnectorCatalogItemDto`, `DiscoveredEntitySchema` (`connections/manifests.py`), OAuth2/mTLS/SASL/SFTP, sync windows & schedules | **Ready** |
| **Canonical Models** | `ModuleManifest.entities` (`EntityDefinition`), Arrow schemas (`SILVER_READINGS_SCHEMA`, `QUARANTINE_READINGS_SCHEMA`), `ObisMappingRegistry` (`energy/entities/models/obis.py`), `EntityRecordIngestorPort` | **Ready** |
| **Versioned Config Engine** | `Policy` (`version`, `is_active`, `scope_json`, `config_json`) + IoC `PolicyTypeDescriptor` (`fields` + validator) in `core/platform/policies/src/policies/domain.py` | **Ready (reusable pattern)** |
| **Pipeline Topology & Dry-Run** | `PipelineGraphSpec` (`connections/domain.py`), `DeclarativePipelineCatalogAdapter`, 4-Stage Surgical Replay + Preview Diff, Byte-Range raw payload viewer | **Read-only ready** |
| **Execution & Multi-Tenancy** | Polars/PyArrow Pre-VEE, Kafka micro-batch bridge, Temporal bulkheads, PG16 RLS (`DEDICATED` + `MULTI_TENANT`), modular React 19 + TanStack Query + `@integrena/ui` | **Ready** |

### Remaining Build Items (~30%)

1. **Serializable `FieldMappingSpec`:** Extract hardcoded source-key aliases and quality maps from `solutions/energy/src/energy/normalizers/ingestors/` and vendor parsers (`itron.py`, `landis_gyr.py`, `siemens.py`, `zonos.py`) into validated, serializable specs compiled into Python/Polars pipelines.
2. **Allowlisted Pure Transform Evaluator:** Implement a deterministic, pure transform registry (`trim`, `upper`, `lower`, `coalesce`, `scale`, `map_enum`, `parse_iso_ts`, `concat`) executed safely on both single records and Polars columns.
3. **Draft → Validate → Publish Pipeline Lifecycle:** Extend `PipelineGraphSpec` with writable, versioned configuration records (reusing the `Policy` pattern) binding `source_connection` → `mapping_spec_id` → `target_connection`.
4. **Stateless Sample-Payload Dry-Run API:** Add a read-only endpoint accepting one discovered sample record plus an unsaved `FieldMappingSpec` and returning the **Mapped Canonical Output + Field-Level Validation Errors** in `<200ms`.
5. **Extensible Model Strategy:** Maintain curated standard canonical models for compliance and performance, with an optional JSON-Schema-backed custom model registry available if future deployments require customer-defined schemas.
6. **Mapping Matrix UI & GitOps Promotion:** Add a form/table-first source→target mapping matrix inside `core/services/web` and idempotent JSON/YAML bundle export/import for air-gapped Dev → Staging → Prod promotion.

### Build Sequence
1. **Backend:** `FieldMappingSpec` + allowlisted transform compiler + stateless sample-payload dry-run API (reusing `Policy` versioning).
2. **UI (Form-First):** **Mapping tab** inside `EntityDetailPage` (source field selector → canonical column + transform chip + live Preview panel).
3. **Studio & GitOps:** Constrained linear **Pipeline Composer** (`Source → Mapping → Filter/Route → Target`) + JSON/YAML bundle export/import.

---

## 4. Core Competitive Strengths of Integrena's Stack

Pairing the declarative mapping layer with Integrena's existing stack delivers enterprise utility capabilities in one unified platform:

| Pillar | What Integrena Delivers |
| :--- | :--- |
| **Durable Orchestration** | **Temporal** — multi-hour HES slice extractions, 429 `Retry-After` waits, signals, crash recovery, and CI history-replay gates |
| **Columnar Scale & Billing Math** | **Polars + PyArrow + Iceberg/ClickHouse** — exact `Decimal(38,12)`, SCD-2 meter joins, 23h/25h DST Pre-VEE, `<2 GB` pod footprint |
| **Burst Resilience & Side-Effect Safety** | **Kafka bulkheads** (500K outage bursts/2 min) + **Two-Phase Delivery Ledger** guaranteeing idempotent OMS/ERP/SAP delivery |
| **Support-First Operations** | **Byte-Range raw inspection**, Quarantine Workbench with actionable `remediation_hint`s, and **4-Stage Surgical Replay + Preview Diff** |
| **Utility Domain Depth** | Built-in **IEC 61968-9 / OBIS / MultiSpeak / SAP IS-U** canonical models and vendor connector packs |
| **Zero-Trust Security & Deployment** | Air-gapped Single-Tenant Utility Cells + optional PG16 RLS Multi-Tenant, IP-pinned SSRF, K8s ESO `..data` secrets, Local PDP AuthZ, and Git-reviewed `2 + N` repos |

---

## 5. Multi-Sector Diversification Roadmap

Integrena's repository topology is already structured for multi-sector reuse:
- **Layer 1 (Industry-Agnostic Engine):** 25 packages under `core/platform/` (`audit`, `authz`, `config`, `connections`, `database`, `delivery_ledger`, `entity_map`, `http_api`, `http_client`, `identity`, `notification`, `olap`, `policies`, `pubsub`, `replay`, `runtime`, `secret_store`, `security`, `seedwork`, `sftp`, `sharding`, `storage`, `strace`, `temporal`, `webhooks`) + `core/connectors/` + `core/services/{api,worker,web}` + `core/ui`.
- **Layer 2 (Pluggable Vertical Packs):** `solutions/energy/` (plus `apps/sample_saas/` serving as the Layer-1 generality canary).

```mermaid
flowchart LR
    P1["Phase 1 (Now): Win Energy Deeply\n(AMI / MDM / HES / CIS / OMS / ERP)"] --> P2["Phase 2: Layer-1 Declarative Mapping UI\n(core/platform + core/services/web)"]
    P2 --> P3["Phase 3: Adjacent Utilities\n(Water & Gas — 85–90% reuse)"]
    P3 --> P4["Phase 4: DER / EV / Renewables\n(80% reuse)"]
    P4 --> P5["Phase 5: Manufacturing / Telecom / Infra\n(65–75% reuse)"]
```

### Expansion Order by Shared DNA
1. **Energy (Now):** Power AMI / MDM / HES / CIS / OMS / ERP.
2. **Water & Gas Utilities (~85–90% reuse):** Shared utility hierarchy, metering, leak/pressure bursts, work orders, SAP/Oracle CIS/ERP, and regulatory audits.
3. **DER / Renewables / EV Charging (~80% reuse):** Shared time-series intervals, outage/fault bursts, settlement, and SCD-2 asset history.
4. **Manufacturing / Telecom Towers / Critical Infrastructure (~65–75% reuse):** Reuse Temporal, Kafka, Polars/Iceberg, Replay, Delivery Ledger, AuthZ, Policies, Notification, and the Layer-1 declarative mapping UI with sector-specific canonical models and edge protocol packs.

### Four Engineering Guardrails for Fast Diversification
1. **Horizontal vs. Vertical Connector Placement:** Keep cross-industry connectors (SAP S/4HANA, Salesforce, ServiceNow, NetSuite, QuickBooks, generic REST/SFTP/Kafka/Webhook) in `core/connectors/`, and sector-specific connectors (Itron, Landis+Gyr, ZONOS, Siemens EnergyIP, SAP IS-U; later OCPP, Modbus, HL7/FHIR) in `solutions/<sector>/`.
2. **Build Declarative Mapping in Layer 1:** Place `FieldMappingSpec`, the allowlisted transform engine, dry-run sample testing, and the mapping/pipeline UI inside `core/platform/*` and `core/services/web` so every new sector inherits them immediately.
3. **Stay 100% Manifest-Driven:** Drive UI discovery, entities, pipelines, policies, AuthZ capabilities, and notification deep links exclusively through `ModuleManifest`, keeping solution code on business-only facades such as `await notify(...)` and keeping Layer 1 free of sector-specific nouns.
4. **Promote on the 2nd Sector (Rule of Two):** Build Energy deeply first; as Sector #2 emerges and shares a concrete capability (such as generic time-series quality rules or MQTT/OPC-UA edge adapters), promote that proven primitive into `core/platform/` or `core/connectors/`.

### Go-to-Market Focus
Win **Energy** deeply first with reference deployments, compliance rigor, and repeatable connector packs. With CI mechanically locking Layer-1 purity (`tach check`, AST guards, platform-only boot, and `apps/sample_saas`), expanding into `solutions/water/` or `solutions/manufacturing/` becomes a fast, additive vertical pack launch.
