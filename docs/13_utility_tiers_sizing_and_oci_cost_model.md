# Utility Categorization Tiers, Cell Sizing & OCI Cost Model

> **Status:** Reference Planning & FinOps Guide (Directional List-Price Estimates)
> **Pricing Basis:** Oracle Cloud Infrastructure (OCI) public Pay-As-You-Go USD list rates (`730 hrs/month`). Actual customer spend will vary with Annual Universal Credit commitments, regional availability, retention mandates, and HA/DR posture. Confirm final quotes in the OCI Cost Estimator before commercial commitments.

---

## 1. Executive Summary

- **Raw data volume (TB) alone must NOT be used to categorize or price utilities.** Two 10M-meter utilities can differ by **5×–10×** in infrastructure cost, onboarding complexity, and compliance risk depending on burst SLA, HES/ERP vendor count, retention, and sovereignty requirements.
- **Architectural cost advantage of Integrena:** Keeping high-volume AMI intervals out of PostgreSQL (storing compressed Parquet/Iceberg on WORM Object Storage, optional ClickHouse hot sink, and reserving PostgreSQL 16 strictly for metadata, device map, delivery ledger, and Temporal persistence) keeps a **10M-meter production utility cell around ~$5.5K–$8.5K/month** on OCI list pricing.
- **Commercial separation rule:**
  - **Size cloud infrastructure** by *data velocity + burst SLA + retention + DR + HSM isolation*.
  - **Categorize and price customers** by *meter count tier + connector/vendor count + compliance/deployment model* — never penalize raw TB stored, or customers will hesitate to retain historical audit trails.

---

## 2. Five Dimensions for Categorizing a Utility

Every prospective utility is classified across five independent dimensions before selecting infrastructure sizing and commercial packaging:

| Dimension | Key Drivers | Spectrum |
| :--- | :--- | :--- |
| **1. Scale & Data Velocity** | Compute, partitioning, object storage | Meter count (`<250K` → `25M+`), interval granularity (`60m` / `15m` / `5m`), register channels (`1` vs `4+`), batch vs continuous streaming |
| **2. Burst & Latency SLA** | Autoscaling headroom, worker pool sizing | Stable urban grid (daily batch) vs hurricane/monsoon/wildfire territory (`<5s` storm-outage E2E SLA) |
| **3. Integration Complexity** *(often #1 onboarding & support cost driver)* | Dedicated `egress` worker pools, parsers, mTLS certs | `1` HES + `1` MDM vs `5+` HES vendors (Itron, Landis+Gyr, Siemens, Sensus, Zonos) + legacy SOAP/XML CIS/ERP/OMS/GIS |
| **4. Isolation & Compliance** | HSM, DR, network topology, audit cost | Managed BYOC (AWS/Azure/GCP/OCI) vs Sovereign Private Cloud vs Air-Gapped On-Prem; Virtual Vault vs Dedicated HSM; NERC-CIP / NIS2 / local residency; `3-yr` vs `7–10 yr` WORM |
| **5. Analytics & AI Posture** | Hot OLAP & future inference spend | Core ingestion & orchestration only vs ClickHouse hot analytics + forecasting/Copilot workloads |

```mermaid
flowchart LR
  subgraph Inputs["Utility Profile (5 Dimensions)"]
    D1["Scale & Velocity"]
    D2["Burst & Latency SLA"]
    D3["Integration Complexity"]
    D4["Isolation & Compliance"]
    D5["Analytics & AI Posture"]
  end

  subgraph Cell["Single-Tenant Utility Cell Sizing"]
    Tier["Utility Tier<br/>(T1 Small / T2 Mid / T3 Large / T4 Mega)"]
    Infra["Cloud Footprint<br/>(OKE + HA PG16 + Iceberg WORM + Streaming)"]
    Pools["Fixed Worker Bulkheads<br/>(stream / critical / default / batch / egress)"]
  end

  D1 & D2 & D4 & D5 --> Infra
  D3 --> Pools
  D1 & D3 & D4 --> Tier
```

---

## 3. Utility Tier Matrix & Monthly OCI Cost Bands

| Tier | Typical Utility Profile | Integration Profile | Compliance / DR Posture | Est. Monthly OCI Spend (USD List) | Est. Annual OCI Spend |
| :--- | :--- | :--- | :--- | :---: | :---: |
| **T1 — Small** *(Municipal / Co-op)* | `< 250K` meters, 15m/60m batch, no ClickHouse *(ref: 150K)* | 1–2 HES, 1 MDM/CIS | Single-region HA, Virtual Vault HSM, 3–7 yr WORM | **$800 – $1,300** | **$10K – $16K** |
| **T2 — Mid-Size** *(Regional Utility)* | `250K – 2M` meters, 15m hybrid batch + outage stream *(ref: 1M)* | 2–3 HES, 1–2 ERP/OMS | Single-region HA, KEDA burst, Virtual Vault HSM, 7 yr WORM | **$1,700 – $2,600** | **$20K – $31K** |
| **T3 — Large** *(Tier-1 IOU / State DISCOM)* | `2M – 15M` meters, 5m–15m, `<5s` storm SLA *(ref: 10M)* | 3–5+ HES, full MDM/CIS/ERP/OMS/GIS | Full HA + storm burst + ClickHouse, 7–10 yr tiered WORM | **$5,500 – $8,500** *(lean: $3.6K–$4.5K)* | **$66K – $102K** *(lean: $43K–$54K)* |
| **T4 — Mega / Sovereign** *(Multi-OpCo / National)* | `15M+` meters or strict multi-region / sovereign mandate *(ref: 25M+)* | 5+ HES, complex legacy estate, per-vendor mTLS pools | Multi-cell or federated, Dedicated Private HSM, cross-region DR | **$12,000 – $18,500+** *(per primary cell)* | **$144K – $222K+** |

> **Note:** Air-gapped on-premises deployments replace cloud OpEx with customer-owned hardware/virtualization CapEx (OpenShift / RKE2 + CloudNativePG + Strimzi + MinIO + OpenBao) delivered via `infra/airgap-bundle/`.

---

## 4. Reference OCI Unit Pricing Assumptions

| Resource | List Rate (USD) | Monthly Unit Equivalent (`730 hrs`) | Notes |
| :--- | :--- | :--- | :--- |
| **OKE Control Plane** | `$0` | `$0 / cluster` | Free managed Kubernetes control plane on OCI |
| **Compute `VM.Standard.E5.Flex`** | `$0.039318 / OCPU-hr`<br/>`$0.0026212 / GB-hr` | `~$28.70 / OCPU-mo`<br/>`~$1.91 / GB-mo` | 1 x86 OCPU = 2 vCPUs. `E4.Flex` saves ~17%; Ampere A1 ARM is lower if multi-arch images are used |
| **OCI Database with PostgreSQL** | `~$0.098 / OCPU-hr` (service fee) + VM | `~$130.86 / OCPU-mo` *(incl. 16 GB RAM/OCPU)* | HA = 2 nodes (Primary + Standby). Storage billed on **actual used** DB Optimized Storage |
| **DB Optimized Storage** | `$0.072 / GB-mo` | `~$73.73 / TB-mo` | Dynamically scales up/down; backups billed at Standard Object Storage rate |
| **Object Storage — Standard** | `$0.0255 / GB-mo` | `~$26.11 / TB-mo` | Hot Iceberg partitions & WORM ingest |
| **Object Storage — Infrequent** | `$0.01 / GB-mo` | `~$10.24 / TB-mo` | Warm historical intervals (months 13–36) + retrieval fee |
| **Object Storage — Archive** | `$0.0026 / GB-mo` | `~$2.66 / TB-mo` | Cold regulatory WORM retention (years 4–7+) |
| **Object Storage API Requests** | `~$0.0034 / 10K req` | Negligible for batched Parquet | Keep file sizes batched (`64–256 MB` Parquet) |
| **OCI Streaming** | `$0.0327 / GB` (PUT+GET)<br/>`$0.00026 / GB-hr` retention | Variable | Max **168h (7-day)** retention; use strictly for events/commands |
| **NAT Gateway** | `$0` | `$0 / mo` | No hourly or per-GB processing fee on OCI |
| **Outbound Internet Egress** | `$0` first 10 TB/mo<br/>`$0.0085 / GB` after | `$0` under 10 TB/mo | Strong TCO advantage for cross-cloud/hybrid connectivity |
| **Flexible Load Balancer** | `~$0.008–$0.011 / Mbps-hr` | `~$7–$8 / mo` per 10 Mbps | Internal private LB; Network Load Balancer is free |
| **OCI Vault (Virtual Vault HSM)** | `$0` (first 20 key versions)<br/>`$0.5334 / key-ver-mo` after | `~$0 – $5 / mo` | Standard HSM-protected CMEK |
| **OCI Virtual Private Vault** | `~$3.72 / hr` | `~$2,716 / mo` | Optional dedicated single-tenant HSM partition |

---

## 5. Worked Component Breakdown by Tier

### 5.1 Reference Deep Dive — 10M-Meter Utility (T3 Large)

**Data Volume Math (15-min intervals):**
- `10,000,000 meters × 96 intervals/day` = **960M readings/day** (~28.8B/month, ~350B/year)
- Compressed Parquet / Apache Iceberg (~10–15 bytes/reading single-channel; 3–4 registers + events/VEE/lineage):
  - **Year 1 active:** `~12–24 TB`
  - **Year 7 cumulative (7-yr WORM):** `~100 TB` (tiered: `20 TB` Standard + `30 TB` Infrequent + `50 TB` Archive = **`~$940/mo`** vs `~$2,550/mo` if left entirely in Standard)
- **PostgreSQL 16 (control/metadata/ledger/Temporal only):** `~1 TB` active (no raw intervals)
- **OCI Streaming (outages + commands only):** `~100–300 GB/month`

| Component | T1 Small (`150K`) | T2 Mid-Size (`1M`) | T3 Large (`10M` Typical) | T4 Mega (`25M+` / cell) |
| :--- | :---: | :---: | :---: | :---: |
| **OKE Workers (`E5.Flex` + block)** | 6–8 OCPU / 48–64 GB<br/>`$280 – $367` | 12–16 OCPU / 96–128 GB<br/>`$553 – $729` | 24 OCPU base (`$1,091`) + 16–36 OCPU burst/ClickHouse (`$704 – $1,585`) | 60–100+ OCPU<br/>`$2,740 – $4,600+` |
| **HA PostgreSQL 16 (2 nodes)** | 2×2 OCPU, 250 GB<br/>`~$547` | 2×4 OCPU, 500 GB<br/>`~$1,096` | 2×8 OCPU, 1 TB<br/>`~$2,203` | 2×16 OCPU, 2–4 TB<br/>`~$4,435 – $4,583` |
| **Object Storage (WORM Iceberg)** | 0.3–2 TB tiered<br/>`$8 – $30` | 2–12 TB tiered<br/>`$52 – $150` | 12–24 TB Yr 1 (`$315–$625`)<br/>100 TB Yr 7 tiered (`~$940`) | 50–300 TB tiered<br/>`$1,300 – $2,800` |
| **Event Bus (Streaming / Kafka)** | `$5 – $10` | `$10 – $25` | `$10 – $50` *(events only)* | `$150 – $1,200` |
| **LB, Logging, Vault & Network** | `$30 – $60` | `$45 – $110` | `$60 – $280` | `$500 – $2,500+` *(incl. >10 TB egress/DR)* |
| **Dedicated Private HSM Vault** | Optional (`+$2,716`) | Optional (`+$2,716`) | Optional (`+$2,716`) | Recommended (`+$2,716`) |
| **Indicative Monthly Total** | **`$870 – $1,015`** | **`$1,750 – $2,110`** | **`$5,500 – $8,500`** *(lean: `$3.6K–$4.5K`)* | **`$12,000 – $18,500+`** |

### 5.2 T3 High-Compliance Scenario (`10M` Meters)
Adding all optional regulatory/DR controls pushes a 10M-meter cell to **`$11,000 – $18,000 / month`**:
- Dedicated Virtual Private Vault (single-tenant HSM partition): **`+$2,716/mo`**
- Upgrade HA PostgreSQL 16 from `2×8` → `2×16` OCPU: **`+$2,094/mo`**
- Cross-region warm DR standby (replica DB + replicated Object Storage + pilot-light OKE): **`+$2,500–$5,000/mo`**
- Streaming **all** raw AMI intervals through OCI Streaming instead of batch Object Storage: **`+$400–$900+/mo`**

---

## 6. Key Architecture & FinOps Guardrails

1. **Never stream bulk AMI intervals through OCI Streaming unless strictly required:**
   - Batch intervals arrive via SFTP / S3-compatible object drops into `batch` workers and Iceberg.
   - Pushing `960M` readings/day (`~6–12 TB/month` compressed) through OCI Streaming incurs PUT+GET metering charges and hits OCI Streaming's **7-day (`168h`) max retention limit**.
   - Reserve Streaming strictly for **real-time outage events, commands, and control signals**. At extreme event throughput or `>7-day` retention requirements, deploy self-managed Strimzi Kafka on OKE or OCI Streaming with Apache Kafka.
2. **Lifecycle tiering on WORM Object Storage saves ~60% by Year 7:**
   - Automate transition rules: `0–12 months` Standard → `13–36 months` Infrequent Access → `37+ months` Archive.
   - On `100 TB` cumulative data, lifecycle tiering drops monthly storage cost from **`~$2,550`** to **`~$940`**.
3. **Right-size worker bulkheads — never multiply Deployments per workflow:**
   - All `100+` business workflows execute inside Integrena's fixed generic SLA bulkheads (`stream`, `critical`, `default`, `batch`, and config-driven `egress` pools).
   - Scale `stream` and `critical` dynamically via KEDA/HPA for storm bursts rather than over-provisioning static 24×7 nodes.
4. **Use OpenTofu + Universal Credit commitments once steady-state is known:**
   - `E4.Flex` or Ampere A1 ARM shapes and 1-to-3-year OCI Universal Credit commitments typically unlock meaningful savings over Pay-As-You-Go list prices.
5. **Never charge customers per GB of retained audit/Iceberg data:**
   - Align commercial tiers with **meter band + connector/HES count + compliance/deployment model**, letting utilities retain full historical telemetry for VEE, audit, and future AI workloads without bill shock.

---

## 7. Mapping Tiers to Integrena Infra (`infra/charts/integrena-cell/`)

| Setting | T1 Small | T2 Mid-Size | T3 Large (`10M`) | T4 Mega (`25M+`) |
| :--- | :--- | :--- | :--- | :--- |
| `workers.stream` (`minReplicas` / `maxReplicas`) | `1 / 4` (KEDA) | `2 / 12` (KEDA) | `4 / 30` (KEDA) | `6 / 60+` (KEDA) |
| `workers.critical` (`minReplicas` / `maxReplicas`) | `1 / 3` | `2 / 8` | `4 / 20` | `6 / 40` |
| `workers.default` (`replicaCount`) | `1–2` | `2` | `3–4` | `4–8` |
| `workers.batch` (`replicaCount`) | `1–2` | `2–3` | `4–6` | `6–12` |
| `workers.egress` | `0–2` vendor pools | `2–3` vendor pools | `3–5+` vendor pools | Per-vendor dedicated pools |
| `optionalComponents.clickhouseHotSink.enabled` | `false` | Optional | `true` | `true` |
| `optionalComponents.polarisIcebergCatalog.enabled` | Optional | `true` | `true` | `true` |
| `worm_retention_days` (OpenTofu) | `1095–2555` (3–7 yr) | `2555` (7 yr) | `2555–3650` (7–10 yr) | `2555–3650` (7–10 yr) |
