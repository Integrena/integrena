# 10 — Complete Repository & File-by-File Directory Structure Blueprint

**Parent Plan:** [master-architecture-plan.md](./master-architecture-plan.md)  
**Companion Doc:** [repo-topology-and-packaging.md](./repo-topology-and-packaging.md)  
**Purpose:** Exact, build-ready directory and file layout for all repositories in the Integrena `2 + N` cloud-agnostic ecosystem so engineers and automation maintain zero structural drift.

---

## 1. Repository Inventory (`2 + N` + Reference Sandbox)

| Repo Name | Count | Owner | Purpose & Publishing Artifacts |
| :--- | :--- | :--- | :--- |
| **`integrena`** | **1** | Core App Engineering | Reusable Platform & Energy Application IP: 29 Python workspace members (`platform/*`, `solutions/energy/*`, `apps/{api,worker}`, `simulators`), React 19 `core/services/web` + `core/ui`, Cosign-signed OCI images (`runtime`, `api`, `web`), simulators, and docs. **Zero cloud-vendor SDKs or IaC code.** |
| **`infra`** | **1** | Cloud & Platform Security | Universal Cloud-Agnostic **Kubernetes Helm Chart (`charts/integrena-cell`)**, thin provider bootstraps (`providers/{aws,azure,gcp,onprem}`), Air-Gap Offline Bundle toolkit, and internal `shared-services` registry. |
| **`utility-<customer>`** *(e.g. `utility-acme-power`)* | **N** *(1 per utility)* | Utility Delivery Team (+ optional utility engineers) | Single-tenant utility flows (plain Python Temporal workflows), custom SAP/MDM mappings, Helm values (`dev`/`qa`/`uat`/`prod`), and thin provider infra pinning `infra==1.x.y`. |
| **`utility-reference-sandbox`** | **1** | Core Platform Engineering (CI) | Golden cookiecutter template & E2E/10M-meter release-certification repo matching `utility-<customer>` 1:1. |

---

## 2. Repo 1: `integrena` — Complete Directory Tree

```text
integrena/
├── .agents/
│   ├── AGENTS.md                                    # Architectural laws (Hexagonal, Option B purity, typing, TDD, OTel)
│   └── skills/                                      # Role playbooks (architect, backend-engineer, frontend-engineer, reviewer, testing)
├── .github/
│   ├── dependabot.yml                               # Weekly grouped SHA-pinned Actions, uv, npm & Docker updates
│   ├── actions/                                     # Repo-local composite actions (actionlint, docs-check)
│   └── workflows/
│       ├── ci.yml                                   # Unified change-gated CI (Python, Web, Docker+Trivy, Docs, actionlint, secret-scan -> quality-gates)
│       ├── release-images.yml                       # 3-stage zero-trust SemVer tag -> Cosign-signed OCI images + SBOM/provenance
│       └── security-audit.yml                       # Weekly CVE & secret drift audit (Trivy fs/images + pnpm audit)
├── .semgrep/
│   └── integrena-rules.yml                          # Cloud-agnostic & enterprise static analysis rules
├── docs/                                            # Application, domain, strategy & solution specs (DevOps docs -> Integrena/infra/docs/)
│   ├── README.md                                    # Canonical master index & role-based reading paths
│   ├── architecture/                                # Platform architecture, Medallion, Temporal, protocols, API/UI & multi-tenancy
│   ├── strategy/                                    # Product roadmap, declarative UI & AI governance/copilot strategy
│   ├── guides/                                      # Developer, QA & local testing guides
│   ├── solutions/energy/                            # Industry-isolated specs (use-cases/, hes-on-demand-profile-read/, vendors/)
│   └── adr/                                         # Architecture Decision Records (0000-template.md + chronological ADRs)
│
├── platform/                                        # LAYER 1: 100% INDUSTRY-AGNOSTIC SINGLE-CAPABILITY LIBRARIES
│   ├── seedwork/                                    # seedwork: Pure stdlib DDD kernel (Result, DomainError, AggregateRoot, prefix IDs, validators)
│   ├── config/                                      # config: Typed Utility Cell env & YAML config (zero runtime cloud discovery)
│   ├── observability/                               # observability: OTel traces/metrics + structlog + PII/secret scrubber
│   ├── secret_store/                                # secret-store: SecretProviderPort + K8s ESO ..data symlink-safe tmpfs loader
│   ├── security/                                    # security: AES-GCM cipher, SSRF URL/IP policy, HMAC-SHA256 webhooks, O(N) scrubber
│   ├── authz/                                       # authz: 4-Layer Local PDP, fail-closed OIDC JWKS, L1 cache
│   ├── database/                                    # database: SQLAlchemy 2.0 async engine, Base, UoW, session runners & COPY bulk ingestor
│   ├── pubsub/                                      # pubsub: Broker-agnostic ports, stream trigger registry, kafka:// (librdkafka) & memory://
│   ├── temporal/                                    # temporal: Domain-agnostic Temporal runtime, worker pool, schedules, 2 MB guard & Replayer
│   ├── strace/                                      # strace: Unified trace events ORM, lineage aggregation & chunked retention
│   ├── replay/                                      # replay: 4-stage audited replay coordinator, ReplayLedgerRecord ORM & PostgreSQL repo
│   ├── notification/                                # notification: 3-stage notification engine (preferences, templates, routes, deliveries, Temporal)
│   ├── audit/                                       # audit: OperatorAuditEntry (audit_log) & RawEventAudit (raw_event_audit) domain/ORM/repos
│   ├── connections/                                 # connections: ConnectionSpec, ConnectionEntityConfig, SyncRun, OAuth2 token store, PipelineGraphSpec
│   ├── delivery_ledger/                             # delivery-ledger: Two-phase crash-safe idempotent outbound DeliveryLedgerEntry & TwoPhaseDeliveryExecutor
│   ├── entity_map/                                  # entity-map: GlobalEntityMapEntry canonical<->external identity crosswalk
│   ├── webhooks/                                    # webhooks: WebhookEndpoint, WebhookEventRoute & discriminator resolution
│   ├── storage/                                     # storage: Pure ObjectStoragePort, PyArrow StorageCodec, ClaimCheckRouter & storage.adapters (obstore/POSIX)
│   ├── sftp/                                        # sftp: Hardened SftpTransferPort & atomic temp+rename SftpOutboundClient
│   ├── http_client/                                 # http-client: IP-pinned SSRF ResilientHttpClient (OAuth2/mTLS/circuit breaker) & XXE-safe SoapMtlsClient
│   ├── olap/                                        # olap: OlapClientPort & ClickHouse HTTP ArrowStream adapter
│   └── ui/                                          # @integrena/ui — Shared React 19 + Radix UI + shadcn + Tailwind v4 primitives
│
├── solutions/                                       # LAYER 2: VERTICAL SOLUTIONS (Strict 1-Way Dependency on platform/*)
│   └── energy/                                      # Energy Utility Vertical Solution
│       ├── canonical/                               # energy-canonical (import: energy_canonical): 100% pure IEC 62056 OBIS + IEC 61968-9 models & rules
│       ├── store/                                   # energy-store (import: energy_store): Energy SQLAlchemy 2.0 ORM models, Data Mappers & PG16 repos
│       ├── ami/                                     # energy-ami (import: energy_ami): 100% source-/sink-agnostic Polars/PyArrow Pre-VEE engine
│       ├── connectors/                              # energy-connectors (import: energy_connectors): HES parsers, discovery, Silver sinks, enterprise adapters
│       └── workflows/                               # energy-workflows (import: energy_workflows): Worker-only Temporal workflows, contracts, activities & ingestors
│
├── apps/
│   ├── api/                                         # Pure HTTP Operations Cockpit API (Composition Root — zero loops/workflows/pubsub/sftp)
│   │   ├── pyproject.toml
│   │   ├── src/api/
│   │   │   ├── main.py                              # FastAPI app factory + OTel middleware
│   │   │   ├── dependencies.py                      # DI Composition Root assembling platform/* & solutions/energy/{canonical,store,ami,connectors}
│   │   │   ├── auth/                                # OIDC JWKS verifier + fail-closed 503 hierarchical Local PDP
│   │   │   ├── application/                         # Co-located CQRS use cases (connections, webhooks, data_explorer, lineage, replay, workflows, notifications)
│   │   │   └── routers/                             # health, lineage, pipelines, extractions, batches, deliveries, meter_events, connections, webhooks, workflows, notifications
│   │   └── tests/
│   │
│   ├── worker/                                      # Dedicated Temporal workload-tier workers & generic Pub/Sub stream bridge runner
│   │   ├── pyproject.toml
│   │   ├── src/worker/
│   │   └── tests/
│   │
│   └── web/                                         # Operations Cockpit UI (React 19 + TS + TanStack + Tailwind v4)
│       ├── package.json
│       ├── tsconfig.json
│       ├── vite.config.ts
│       └── src/
│           ├── domain/                              # Pure TS models & enums
│           ├── ports/                               # Repository & navigation interfaces
│           ├── adapters/http/                       # Typed HTTP client + Zod schemas + mappers
│           ├── application/                         # TanStack Query keys & hooks
│           ├── presentation/                        # layout, health, pipelines, extractions, lineage, quarantine, replay, explorer, connections
│           ├── routes/                              # TanStack Router file-based routes
│           └── testing/                             # In-memory fakes & Vitest fixtures
│
├── migrations/                                      # Repo-root Utility Cell Alembic Composition Root
├── scripts/
│   └── check_coverage.py                            # Per-package coverage enforcer (>=90% pure domain, >=80% all other packages)
│
├── simulators/                                      # Zero-external-dependency utility simulators & outage burst benchmarks
│   ├── src/simulators/{common,hes,cis,gis,eam,mdm,oms,control,replay_gate,outage_burst_bench}/
│   └── fixtures/temporal_histories/                 # Append-only golden Temporal replay history fixtures
│
├── docker/
│   ├── Dockerfile.runtime                           # Base Python 3.13 worker & migrator OCI image
│   ├── Dockerfile.api                               # Pre-built pure HTTP FastAPI Ops API image (excludes workflows/worker/pubsub/sftp/simulators)
│   ├── Dockerfile.web                               # Pre-built static Nginx Ops UI image
│   └── docker-compose.local.yml                     # Postgres 16 + Temporal + Redpanda + RustFS + Polaris + ClickHouse + OpenObserve
│
├── .env.example                                     # Single Source of Truth local & CI environment config
├── pyproject.toml                                   # uv workspace root + ruff + mypy --strict + pytest config
├── pnpm-workspace.yaml                              # pnpm workspace for core/services/web + core/ui
└── tach.toml                                        # Enforced acyclic 2-layer dependency graph across all Python packages
```

---

## 3. Repo 2: `infra` — Cloud-Agnostic Helm & Multi-Cloud/On-Prem Bootstrap

*(Full specification in [cloud-agnostic-and-onprem-deployment.md](https://github.com/Integrena/infra/blob/development/docs/architecture/cloud-agnostic-and-onprem-deployment.md))*

```text
infra/
├── charts/integrena-cell/                           # Universal K8s Helm Chart (EKS / AKS / GKE / OpenShift / Bare-Metal)
├── providers/
│   ├── aws/                                         # Thin AWS bootstrap (VPC, EKS, RDS, MSK, S3 WORM, KMS, ESO)
│   ├── azure/                                       # Thin Azure bootstrap (VNet, AKS, PG Flex, Event Hubs, Blob, Key Vault)
│   ├── gcp/                                         # Thin GCP bootstrap (VPC, GKE, Cloud SQL, Kafka, GCS, Secret Manager)
│   └── onprem/                                      # On-Prem K8s Operators (CloudNativePG, Strimzi/Redpanda, MinIO, OpenBao, Keycloak)
├── airgap-bundle/                                   # Offline Cosign-signed image + Helm tarball packager & verifier
├── shared-services/                                 # Internal software factory (OCI container + Helm + PyPI registry)
└── tests/                                           # helm unittest + kubeconform + IaC security contract tests
```

---

## 4. Repos 3..N: `utility-<customer>` — Complete Directory Tree

Example: `utility-acme-power` (identical structure used by `utility-reference-sandbox`):

```text
utility-acme-power/
├── .github/
│   └── workflows/
│       ├── ci.yml                                   # ruff + mypy --strict + pytest + Temporal Replayer history gate
│       ├── provision-infra.yml                      # Stateful cell-infra stack (CAB manual approval for prod)
│       └── deploy-apps.yml                          # Stateless cell-apps stack (Dev -> QA -> UAT -> Prod)
├── src/utility_acme/
│   ├── __init__.py
│   ├── pipeline_manifest.py                         # Registers static PipelineGraphSpec nodes/edges for web
│   ├── flows/                                       # Plain Python Temporal Workflows (Git-diffable, unit-tested)
│   │   ├── mdm_hes_extract.py                       #   Parent + per-HES Child Workflow (streaming/consolidated)
│   │   ├── ami_batch_ingest.py                      #   S3 Bronze drop -> Polars Silver -> MDM Kafka/S3
│   │   ├── sap_isu_billing_sync.py                  #   Transactional billing reads & meter swaps -> SAP IS-U
│   │   └── maximo_work_order_sync.py                #   Transactional Field Work Order <-> CIS sync
│   ├── mappers/                                     # Utility-specific SAP Z-table & business rules (100% pure Python)
│   │   ├── sap_isu_z_tables.py
│   │   └── oracle_mdm_projections.py
│   └── workers/                                     # Physically isolated bulkhead entrypoints (1 container per role)
│       ├── outage_burst_worker.py                   #   Kafka micro-batch -> PG COPY + <1s OMS publish
│       ├── ami_bulk_worker.py                       #   Temporal ami-bulk worker (high-RAM Polars/Arrow)
│       └── command_erp_worker.py                    #   Temporal commands-erp + hes-* rate-limited workers
├── config/                                          # Non-secret declarative config per environment
│   ├── base.yaml                                    #   Shared SLAs, OBIS mappings, retry policies
│   ├── dev.yaml                                     #   Dev endpoints, Kafka topics, HES concurrency limits
│   ├── qa.yaml
│   ├── uat.yaml
│   └── prod.yaml                                    #   Secrets NEVER stored here (logical secret_ref keys mounted via K8s ESO)
├── deploy/                                          # Customer's live deployment (AWS / Azure / GCP / On-Prem K8s)
│   ├── helm/                                        #   Overrides infra/charts/integrena-cell==1.x.y
│   │   ├── values-base.yaml
│   │   ├── values-dev.yaml
│   │   ├── values-qa.yaml
│   │   └── values-prod.yaml
│   └── infra/                                       #   Thin provider stack calling ONE of providers/{aws,azure,onprem}
│       ├── main.tf (or __main__.py)
│       ├── dev.tfvars
│       ├── qa.tfvars
│       └── prod.tfvars
├── tests/
│   ├── unit/                                        # Pure mapper & Temporal time-skipping workflow tests
│   ├── replay_histories/                            # Exported prod Temporal JSON histories for CI Replayer gate
│   └── fixtures/                                    # Sanitized utility sample payloads (CMEP / MultiSpeak / ZONOS)
├── Dockerfile                                       # FROM registry/integrena-runtime:1.x.y + COPY src/ config/
├── pyproject.toml                                   # Pins integrena-* == 1.x.y (explicit CAB-approved upgrades)
└── README.md                                        # Utility runbook (contacts, CAB freeze dates, SLAs)
```

---

## 5. Strict Placement & Anti-Entropy Rules (Enforced in CI)

1. **Zero Circular Imports (`tach.toml`):** `platform/*` (100% industry-agnostic capabilities) → `solutions/energy/{canonical,store,ami,connectors,workflows}` → `{apps/api, apps/worker}`. Never import upward; `platform/*` MUST NEVER import `solutions/*`, `apps/api` MUST NEVER import `solutions/energy/workflows`, and `solutions/energy/ami` MUST NEVER depend on `solutions/energy/connectors` or `storage.adapters`.
2. **Co-Located CQRS DTOs:** Command and Query frozen dataclasses live directly inside the Use Case file that handles them (`solutions/energy/ami/src/energy_ami/pipeline/*.py`, `apps/api/src/api/application/*.py`) — never create a monolithic `dto.py` god file.
3. **Zero Utility-Specific Hardcoding in `integrena`:** Custom SAP Z-tables, customer-specific tariff schedules, and customer sample meter data belong **strictly** inside `utility-<customer>`, never in `integrena`.
4. **One Single Development Migration File:** Keep a single clean `0001_initial_utility_cell_schema.py` inside repo-root `migrations/versions/` (`migrations/alembic.ini`) during active V1 development, amended in place until first production utility cutover.
5. **Single Image per Utility, Multiple Entrypoints:** `utility-<customer>/Dockerfile` builds **one** immutable Cosign-signed OCI image per release, deployed as physically isolated Kubernetes Deployments via distinct command entrypoints (`outage_burst_worker`, `ami_bulk_worker`, `command_erp_worker`).
