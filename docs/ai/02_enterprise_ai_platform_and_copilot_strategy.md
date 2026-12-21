# 02 — Enterprise AI Platform & Ops Copilot Strategy

> [!NOTE]
> **Roadmap Status — Future Horizon (Not Immediate Build):**
> Immediate execution focus is winning production **Energy sector** solutions first (**NIVRA** Utility Cells → **NOVA Insights** live). The Layer 3 AI platform, visual declarative authoring canvas, and Ops Copilot described below are long-term roadmap capabilities built gradually on top of proven production cells.

## 1. Executive Thesis

Integrena can deliver **enterprise-grade industrial AI outcomes comparable to C3.ai** — unified semantic object modeling, predictive machine learning, drift monitoring, and a generative Ops Copilot — **on a cleaner, faster, open-protocol foundation** tailored first for Energy utilities and extensible to future sectors.

The critical differentiator is **layering AI on top of an already-reliable data foundation**:
- **NIVRA (Layer 1 — Integration & Reliability):** Solves the hardest problem in enterprise AI — getting clean, reconciled, crash-safe multi-vendor data in (HES, MDM, CIS/ERP, EAM, GIS, OMS).
- **NOVA Insights (Layer 2 — Lakehouse & Hot OLAP):** Exposes one governed, time-travelable Apache Iceberg copy (Polaris) alongside sub-second ClickHouse serving.
- **Enterprise AI & Ops Copilot (Layer 3 — Intelligence & Action):** Adds open-source feature engineering, model lifecycle governance, high-ROI vertical AI applications, and an RBAC-gated Ops Copilot **without coupling or compromising NIVRA's critical data-sync path**.

---

## 2. Target Three-Layer Architecture

All AI capabilities execute **inside each customer's isolated Single-Tenant Utility Cell** and preserve Integrena's strict 2-layer Hexagonal separation (`core/platform/*` industry-agnostic vs. `solutions/energy/*` vertical apps).

```mermaid
flowchart LR
  subgraph L1["Layer 1: NIVRA (Operational Data Foundation)"]
    SRC["HES / MDM / CIS / EAM / GIS / OMS"] --> ING["Crash-Safe Ingestion + Pre-VEE + Quarantine"]
    ING --> PG["PostgreSQL 16 (Operational & Audit)"]
    ING --> BR["Bronze WORM Object Storage (sha256)"]
    ING --> SP["Silver Parquet (Canonical SCD Type-2)"]
  end

  subgraph L2["Layer 2: NOVA Insights (Governed Lakehouse & OLAP)"]
    SP --> ICE["Apache Iceberg via Polaris<br/>(ACID Time-Travel Snapshots)"]
    SP --> CH["ClickHouse (ArrowStream)<br/>(Sub-Second Hot Features & SLAs)"]
  end

  subgraph L3["Layer 3: Enterprise AI Platform & Vertical Apps"]
    ICE --> FE["Feature Engineering & Training<br/>(Polars / PyTorch / Ray / MLflow)"]
    CH --> INF["Real-Time & Batch Inference<br/>(Versioned Model Registry + Drift)"]
    FE --> INF
    INF --> PRED["Audited Prediction Records<br/>(model_version + iceberg_snapshot_id)"]
    CH --> COP["RBAC-Gated Ops Copilot<br/>(Tool-Calling over Approved Read APIs)"]
    PG --> COP
    COP --> HITL["Human-in-the-Loop Approval<br/>(Explicit Operator Action Required)"]
  end
```

### Architectural Boundaries (Non-Negotiable)
- **Zero Impact on Critical Sync:** ML training, batch inference, and LLM tool calls run on isolated compute pools and **never** sit in the critical HES → MDM or Real-Time Outage (`<5s` SLA) path.
- **Cloud-Agnostic & Open Protocols:** Built on Apache Iceberg, ClickHouse, Polars/PyArrow, MLflow, OpenTelemetry (OTLP), and pluggable model endpoints (`Protocol`-isolated adapters for self-hosted/air-gapped or private-VPC models).
- **Industry-Agnostic Platform Core:** Feature registry contracts, model lineage schemas, drift telemetry, and Copilot tool-dispatch guardrails live in `core/platform/*` so future sectors inherit the full AI platform without code forks.
- **Zero Dynamic User Code in DB:** Models, feature pipelines, and Copilot tools are versioned, CI-tested artifacts deployed via GitOps (`infra`), not ad-hoc runtime scripts stored in PostgreSQL.

---

## 3. What Integrena Already Has (~70% of the Hardest Foundation)

| Enterprise AI Pillar | Existing Integrena Asset | Status |
| :--- | :--- | :---: |
| **Canonical Semantic Object Graph** | `energy_canonical` (SCD Type-2 `MeterAsset`, `Consumer`, `Premise`, `ServicePoint`, `ServiceOrder`, `WorkOrder`, `GridTopology`, `MeterEvent`) | Ready |
| **Reliable Multi-Vendor Data Plumbing** | NIVRA connectors, Pre-VEE, Quarantine-and-Continue, Two-Phase Delivery Ledger, DLQ, and 4-Stage Surgical Replay | Ready |
| **Reproducible Raw Evidence** | Bronze WORM object storage with `sha256` + `BatchManifest` | Ready |
| **Time-Travel ML Training Store** | Silver Parquet + Apache Polaris (Iceberg REST catalog) | Wired |
| **Sub-Second Feature & SLA Serving** | ClickHouse `ArrowStream` behind `SilverReadingsSinkPort` / `SilverReadingsQueryPort` | Wired |
| **Security, Isolation & Auditability** | Single-Tenant Utility Cells, OIDC + 4-Layer Local PDP AuthZ, PII scrubbing, immutable `audit_log` | Ready |
| **Traceability & Diagnosis** | Global Lineage Search (`correlation_id`), plain-English `remediation_hint`s | Ready |

---

## 4. What Layer 3 Adds

### 4.1 Open-Source Feature Store & ML Lifecycle (`core/platform/ai*`)
- **Feature Pipelines:** Deterministic Polars/PyArrow jobs computing rolling time-window features from Iceberg/ClickHouse (e.g., 7/30/90-day consumption drop ratios, voltage sag counts, feeder outage frequency, zero-consumption streaks).
- **Model Registry & Experiment Tracking:** Self-hosted **MLflow** (backed by PostgreSQL + S3-compatible object storage inside the utility cell) tracking model artifacts, metrics, hyperparameters, and exact **`iceberg_snapshot_id`** training provenance.
- **Drift & Quality Monitoring:** Automated input-feature drift and prediction distribution monitoring emitted via OpenTelemetry metrics and routed through the existing business-only `notify()` facade when thresholds breach.

### 4.2 High-ROI Vertical Energy AI Applications (`solutions/energy/*`)
Start with narrow, measurable business outcomes — each consuming canonical entities and publishing audited prediction records back through typed ports:

1. **Non-Technical Loss (NTL) / Theft & Meter Tamper Detection** *(Highest immediate ROI)*
   - Joins AMI interval anomalies, tamper/magnet `MeterEvent`s, consumption drop vs. peer feeder group, and `Consumer` tariff metadata.
   - Outputs ranked inspection candidates with plain-English feature attribution (e.g., *"-68% kWh post-reset vs. feeder baseline + 3 cover-open events"*) and optionally creates reviewable `WorkOrder` drafts.
2. **Predictive Transformer & Feeder Asset Health**
   - Combines `WorkOrder` repair history (EAM), sustained overload/voltage deviations (AMI), feeder topology (`GridTopology` GIS), and historical outage clusters.
   - Outputs remaining-useful-life / failure-risk scores to prioritize preventive maintenance before storm season.
3. **Storm Outage Impact Forecasting & Crew Dispatch Readiness**
   - Combines live outage clusters, historical feeder failure behavior, crew backlog (`WorkOrder`s), and external weather feeds.
   - Produces probabilistic feeder-level restoration estimates and staging recommendations for OMS operators.

### 4.3 RBAC-Gated Ops Copilot (Read-Only + Human-in-the-Loop)
- Embedded directly in the **Operations Cockpit** as an assistant over live operational state and NOVA Insights.
- Uses **strictly typed, allow-listed tool calls** backed by existing APIs/ports:
  - ClickHouse analytical aggregations (SLA compliance, feeder rollups, anomaly slices)
  - Global Lineage Search (`correlation_id` root-cause explanations)
  - Quarantine summaries and `remediation_hint` synthesis
  - Connections health and recent workflow/schedule failure diagnostics
- Example operator prompt: *"Which feeders in `div_north` had more than 3 repeat outages and failed VEE this week, and what is the likely root cause?"*
- **Zero-Bypass Execution Model:** Every tool call executes with the **calling user's OIDC identity and 4-Layer Local PDP scope** (`viewer`, `operator`, `admin` + org-unit boundaries). Any mutating action (replay, schedule pause, work-order creation, device command) is proposed as a **preview/draft requiring explicit human confirmation** — never executed autonomously.

---

## 5. Authoring & UX Model — One Engine, Two Surfaces

Rather than choosing between opaque code-only systems and database-only visual builders, Integrena follows a **Git-backed declarative spec model** paired with a **visual pipeline canvas** over those exact same specs (similar to Terraform + Argo CD or dbt + Lineage UI).

| Dimension | Database-Only Visual Graphs | Git-Backed Typed Specs + Visual Canvas |
| :--- | :--- | :--- |
| **Diff & Human Review** | Opaque coordinate/graph blobs; subtle logic changes are hard to spot | Clean line-by-line PR diff (`+ threshold: 0.72`) |
| **Automated Verification** | Difficult to run unit, golden-file, or Temporal Replay tests | Full CI gates (schema validation, `mypy`, golden files, dry-run diff, Replay Gate) |
| **AI Self-Healing Loop** | Weak or late runtime UI errors | Exact machine-readable compiler/validator errors AI fixes deterministically |
| **Rollback & Recovery** | Fragile manual export/import | Instant `git revert` + GitOps sync |
| **Regulatory Audit Trail** | Custom history tables required | Native *who / what / why / tested / approved* record in Git |
| **OT & Analyst Usability** | Visual clarity | **Same visual clarity** — live UI renders the exact spec graph |

### Operating Model
- **Single Source of Truth (Git):** Typed declarative specs (schemas, vendor mappings, Pre-VEE rules, feature views, model configs, alert thresholds) live in Git and deploy identically via GitOps (`infra`).
- **Surface 1 — AI Coding Agents & Solution Engineers:** Author and evolve typed specs directly in Git, passing schema validation, dry-run preview diffs, and CI gates before merge.
- **Surface 2 — Utility OT & Operations Analysts:** Use an interactive visual topology canvas to inspect live throughput, quarantine, lineage, and SLA overlays, and perform **constrained declarative edits** that compile back into a **Git PR** (never mutating production DB state directly).

### Five Design Constraints
1. **Zero Dual Architecture:** One typed spec format and one execution engine serve both code-authored and UI-guided pipelines.
2. **Declarative Data Over Dynamic Code:** AI agents generate validated declarative specs and PR-gated modules — never arbitrary un-sandboxed runtime code inside live Temporal workflows or PostgreSQL.
3. **Distinct Persona Ergonomics:** Optimize Git/PR/CI workflows for engineers and AI agents; optimize visual topology, blast-radius previews, and guided forms for utility operators.
4. **Regulatory Change Control:** PR-backed approvals and CI logs satisfy NERC CIP, SOC 2, and utility audit requirements natively.
5. **Visual Sequencing:** Ship the **live topology viewer + constrained config editor** first; introduce full drag-and-drop canvas authoring only after declarative spec schemas stabilize across real production Energy cells.

---

## 6. Regulatory, Security & Governance Guardrails

| Guardrail | Design Requirement |
| :--- | :--- |
| **Single-Tenant Sovereignty** | Training data, feature tables, model weights, vector indices, and Copilot prompts stay strictly inside the customer's cell (including air-gapped on-prem LLM hosting where required). |
| **Prediction Auditability** | Every persisted prediction stores `model_name`, `model_version`, `iceberg_snapshot_id`, `feature_window_utc`, `score`, and `explanation_factors` for regulatory defense. |
| **AuthZ Parity on Copilot** | Copilot can only read records the signed-in principal is authorized to see; unmasked PII access still enforces fail-closed audit-first guards **before** DB reads. |
| **Scrubbed Telemetry & Prompts** | Pass all prompts, tool outputs, and model logs through `security.scrubber` before persistence or observability export. |
| **Fail-Closed Fallbacks** | If ClickHouse, MLflow, or the LLM endpoint is unavailable, NIVRA core ingestion/delivery continues unaffected and the UI degrades cleanly with actionable error states. |
| **Deterministic Core Untouched** | AI components never enter Temporal workflow decision logic directly; inference runs in isolated activities with explicit timeouts and bounded retries. |

---

## 7. Phased Delivery Roadmap

| Phase | Milestone | Exit Criterion |
| :--- | :--- | :--- |
| **Phase A** | **Win Production Energy Cells (NIVRA)** *(Immediate Focus — Next: OCI deployment)* | Live utility cells running reliably with clean Bronze/Silver/Postgres data flow and full observability. |
| **Phase B** | **NOVA Insights Live (Lakehouse + Hot OLAP)** | Polaris Iceberg snapshots and ClickHouse `ArrowStream` serving production SLA & anomaly dashboards (`<200ms` P95). |
| **Phase C** | **Layer 3 AI Foundation + First Vertical App** *(Future)* | Open-source MLflow + Polars feature pipeline producing audited **NTL / Theft Detection** predictions with `iceberg_snapshot_id` lineage. |
| **Phase D** | **Visual Canvas, Ops Copilot & Multi-Sector Reuse** *(Future)* | Live PR-emitting declarative topology canvas and RBAC-gated Ops Copilot in Operations Cockpit; expand to Predictive Asset Health, Storm Forecasting, and additional sectors via shared `core/platform/ai*` contracts. |

---

## 8. Related Documentation

- [00_master_architecture_plan.md](../00_master_architecture_plan.md) — Single-Tenant Utility Cells, phased roadmap, and architectural laws
- [02_canonical_domain_and_medallion_data_architecture.md](../02_canonical_domain_and_medallion_data_architecture.md) — SCD Type-2 canonical model and Bronze/Silver Medallion design
- [06_energy_operations_cockpit_and_api.md](../06_energy_operations_cockpit_and_api.md) — Operations Cockpit API and UI surface
- [07_infrastructure_security_and_utility_cells.md](../07_infrastructure_security_and_utility_cells.md) — Zero-trust isolation, Local PDP AuthZ, and secret management
- [12_local_manual_testing_guide.md](../12_local_manual_testing_guide.md) — Local Utility Cell verification across Core and Analytics (`Polaris` + `ClickHouse`) profiles
- [01_ai_coding_context_and_governance_architecture.md](./01_ai_coding_context_and_governance_architecture.md) — Engineering governance for AI-assisted development
