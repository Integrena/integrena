# 10 — Complete Repository & File-by-File Directory Structure Blueprint

**Parent Plan:** [master-architecture-plan.md](./master-architecture-plan.md)  
**Companion Doc:** [repo-topology-and-packaging.md](./repo-topology-and-packaging.md)  
**Purpose:** Exact, build-ready directory and file layout for all repositories in the Integrena `2 + N` cloud-agnostic ecosystem so engineers and automation maintain zero structural drift.

---

## 1. Repository Inventory (`2 + N` + Reference Sandbox)

| Repo Name | Count | Owner | Purpose & Publishing Artifacts |
| :--- | :--- | :--- | :--- |
| **`integrena`** | **1** | Core App Engineering | Reusable Platform, Connectors & Solution IP: 3-root Python workspace (`core/platform/*`, `core/services/{api,worker}`, top-level `connectors/`, `solutions/energy/`, `apps/sample_saas/`, `apps/gridtwin/`), React 19 `core/services/web` + `core/ui`, Cosign-signed OCI images (`runtime`, `api`, `web`), simulators, and docs. **Zero cloud-vendor SDKs or IaC code.** |
| **`infra`** | **1** | Cloud & Platform Security | Universal Cloud-Agnostic **Kubernetes Helm Chart (`charts/integrena-cell`)**, thin provider bootstraps (`providers/{aws,azure,gcp,onprem}`), Air-Gap Offline Bundle toolkit, and internal `shared-services` registry. |
| **`utility-<customer>`** *(e.g. `utility-acme-power`)* | **N** *(1 per utility)* | Utility Delivery Team (+ optional utility engineers) | Single-tenant utility flows (plain Python Temporal workflows), custom SAP/MDM mappings, Helm values (`dev`/`qa`/`uat`/`prod`), and thin provider infra pinning `infra==1.x.y`. |
| **`utility-reference-sandbox`** | **1** | Core Platform Engineering (CI) | Golden cookiecutter template & E2E/10M-meter release-certification repo matching `utility-<customer>` 1:1. |

---

## 2. Repo 1: `integrena` — Complete Directory Tree

```text
integrena/
├── .agents/
│   ├── AGENTS.md                                    # Architectural laws (Hexagonal, Option B purity, typing, TDD, OTel)
│   └── skills/                                      # Role playbooks (architect, backend-engineer, frontend-engineer, reliability-engineer, reviewer, testing)
├── .github/
│   ├── dependabot.yml                               # Weekly grouped SHA-pinned Actions, uv, npm & Docker updates
│   ├── actions/                                     # Repo-local composite actions (actionlint, docs-check)
│   └── workflows/
│       ├── ci.yml                                   # Unified change-gated CI (Python, Web, Docker+Trivy, Docs, actionlint, secret-scan -> quality-gates)
│       ├── e2e-certification.yml                    # Nightly full-stack live cell certification (Infra, 6 Flows, Toxiproxy/GridTwin Chaos, Playwright+axe-core)
│       ├── release-certification.yml                # Pre-release SLA gate (Hypothesis nightly fuzzing, k6 99.9% uptime load/soak, Chaos & All-6-Flow)
│       ├── release-images.yml                       # 3-stage zero-trust SemVer tag -> Cosign-signed OCI images + SBOM/provenance
│       └── security-audit.yml                       # Weekly CVE & secret drift audit (Trivy fs/images, pip-audit & pnpm audit)
├── .semgrep/
│   └── integrena-rules.yml                          # Cloud-agnostic & enterprise static analysis rules
├── docs/                                            # Application, domain, strategy & solution specs (DevOps docs -> Integrena/infra/docs/)
│   ├── README.md                                    # Canonical master index & role-based reading paths
│   ├── architecture/                                # Platform architecture, Medallion, Temporal, protocols, API/UI & multi-tenancy
│   ├── strategy/                                    # Product roadmap, declarative UI & AI governance/copilot strategy
│   ├── guides/                                      # Developer, QA & SRP testing/certification playbooks (guides/testing/)
│   ├── solutions/energy/                            # Industry-isolated specs (use-cases/, hes-on-demand-profile-read/, vendors/)
│   └── adr/                                         # Architecture Decision Records (0000-template.md + chronological ADRs)
│
├── core/
│   ├── platform/                                    # LAYER 1: 100% INDUSTRY- & APP-AGNOSTIC CAPABILITY LIBRARIES
│   │   ├── seedwork/                                # seedwork: Pure stdlib DDD kernel (Result, DomainError, AggregateRoot, concurrency, retry_policy, protocols)
│   │   ├── config/                                  # config: Typed Utility Cell env & YAML config (zero runtime cloud discovery)
│   │   ├── observability/                           # observability: OTel traces/metrics + structlog + PII/secret scrubber
│   │   ├── secret_store/                            # secret-store: SecretProviderPort + K8s ESO ..data symlink-safe tmpfs loader
│   │   ├── security/                                # security: AES-GCM cipher, SSRF URL/IP policy, HMAC-SHA256 webhooks, O(N) scrubber
│   │   ├── authz/                                   # authz: 4-Layer Local PDP, fail-closed OIDC JWKS, L1 cache
│   │   ├── identity/                                # identity: Control-plane AuthN directory (domain, ports, application, adapters)
│   │   ├── database/                                # database: SQLAlchemy 2.0 async engine, Base, UoW, session runners & COPY bulk ingestor
│   │   ├── sharding/                                # sharding: Optional multi-tenant cell routing & RLS overlay engine
│   │   ├── pubsub/                                  # pubsub: Broker-agnostic ports, stream trigger registry, kafka:// (librdkafka) & memory://
│   │   ├── temporal/                                # temporal: Domain-agnostic Temporal runtime, worker pool, schedules, 2 MB guard, Replayer & PostgreSQL CQRS index (`temporal.index`)
│   │   ├── strace/                                  # strace: Unified trace events ORM, lineage aggregation & chunked retention
│   │   ├── replay/                                  # replay: 4-stage audited replay coordinator, ReplayLedgerRecord ORM & PostgreSQL repo
│   │   ├── notification/                            # notification: 3-stage notification engine + simple business notify() facade
│   │   ├── audit/                                   # audit: OperatorAuditEntry (audit_log) & RawEventAudit (raw_event_audit) domain/ORM/repos
│   │   ├── connections/                             # connections: ConnectionSpec, ConnectionEntityConfig, SyncRun, OAuth2 token store, PipelineGraphSpec
│   │   ├── correlation/                             # correlation: Generic async callback correlation store (platform_workflow_correlations) & signal resolver
│   │   ├── delivery_ledger/                         # delivery-ledger: Two-phase crash-safe idempotent outbound DeliveryLedgerEntry & TwoPhaseDeliveryExecutor
│   │   ├── entity_map/                              # entity-map: Hub-and-Spoke GlobalEntityMapEntry (domain/), EntitySyncRoute policies & route-projected echo/conflict engine
│   │   ├── entity_sync/                             # entity-sync: Industry-agnostic 2-Way CRUD Entity Sync engine, ConnectionEntitySyncWorkflow, EntityInitialPushWorkflow, Match/Merge & Kafka stream processors
│   │   ├── webhooks/                                # webhooks: WebhookEndpoint, WebhookEventRoute & discriminator resolution
│   │   ├── policies/                                # policies: Industry-agnostic named Policy Registry & IoC PolicyTypeRegistry
│   │   ├── calendars/                               # calendars: Industry-agnostic Operational Calendar (holidays, observances, moratoriums, blackouts)
│   │   ├── runtime/                                 # runtime: Declarative ModuleManifest loader, auto-wiring api/worker resolvers & migrator CLI
│   │   ├── http_api/                                # http-api: Shared FastAPI host services, AuthZ dependencies, PlatformCommandCorrelationResolver
│   │   ├── storage/                                 # storage: Pure ObjectStoragePort, PyArrow codecs, bomb-safe parquet_reader, ClaimCheckRouter & adapters
│   │   ├── sftp/                                    # sftp: Hardened SftpTransferPort & atomic temp+rename SftpOutboundClient
│   │   ├── http_client/                             # http-client: IP-pinned SSRF ResilientHttpClient (OAuth2/mTLS/circuit breaker), json_fetch & XXE-safe SoapMtlsClient
│   │   └── olap/                                    # olap: OlapClientPort & ClickHouse HTTP ArrowStream adapter
│   ├── control-plane/                               # Optional multi-tenant SaaS Control Plane (never shipped in Utility Cell images)
│   ├── ui/                                          # @integrena/ui — Shared theme.css, AppShell, AppThemeProvider, PageState & Radix/shadcn primitives
│   └── services/
│       ├── api/                                     # Pure HTTP Operations Cockpit API Host (auto-wires enabled solutions via ModuleManifest)
│       ├── worker/                                  # Dedicated Temporal workload-tier workers & Pub/Sub stream bridge (zero solution imports)
│       └── web/                                     # Operations Cockpit UI (React 19 + TS + TanStack + Tailwind v4 + Playwright/axe-core e2e/)
│
├── connectors/                                      # LAYER 2A: EXTERNAL APP & PROTOCOL DRIVERS (ZERO solutions/* imports)
│   ├── pyproject.toml                               # Minimal base deps (API-safe); optional [clients] & [parsers] extras for workers
│   └── src/connectors/
│       ├── contracts/                               # Container-safe manifest, pagination, webhook & client protocol contracts
│       ├── registry.py                              # Built-in 16-connector manifest catalog (API-safe, zero heavy SDK imports)
│       ├── runtime/                                 # Worker-only transport helpers, outbound wire registries, XML/SOAP & manifest loader
│       ├── protocols/{generic_rest,kafka,sftp,webhook}/
│       └── apps/{esri,ibm_maximo,itron,itron_ee,landis_gyr,oms,oracle_ccb,oracle_mdm,sap_isu,sensus,siemens,zonos}/
│           ├── manifest.py                          #   API-safe connector metadata & entity catalog
│           ├── client.py / parsers.py               #   Wire client & raw protocol parser (optional per app)
│           └── entities/                            #   Reusable fetch/upsert entity operations (zero domain/business rules)
│
├── solutions/                                       # LAYER 2B: VERTICAL BUSINESS SOLUTIONS (4-Folder Option A + manifest.py)
│   └── energy/
│       ├── pyproject.toml                           # PEP 621 entry point: integrena.modules energy = energy.manifest:build_module
│       └── src/energy/
│           ├── manifest.py                          # Pure declarative ModuleManifest (entity_table_specs, orphan_check_rules, lazy CallableRefs ONLY)
│           ├── domain/                              # Pure IEC 62056 OBIS + IEC 61968-9 models, topics, policies, rules, VEE engine, catalog & entity_specs
│           ├── mappers/                             # Source-to-canonical entity registry, parsers, SAP IS-U, ZONOS & MDMS Kafka mappers
│           ├── data/                                # ALL persistence & storage adapters: tables/, repositories/, ingestors.py, read_models/, lakehouse/, erp/, migrations/ (zero http_api/fastapi)
│           └── use_cases/                           # STRICTLY Energy business vertical slices (0-byte __init__.py; zero _shared/cockpit/data_explorer/extensions/sqlalchemy)
│               ├── outage_detection/                #   escalation_workflow.py, stream_ingestion/, oms_publisher.py, routes.py, wiring.py
│               ├── remote_disconnection/            #   workflow.py, activities/, dispatchers/, commands.py, routes.py, wiring.py
│               ├── bulk_ami_extract/                #   workflow.py, child_workflow.py, activities/, slice_matcher.py, batch/quarantine queries & routes, wiring.py
│               ├── consumer_sync/                   #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for Consumer)
│               ├── premise_sync/                    #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for Premise)
│               ├── service_point_sync/              #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for ServicePoint)
│               ├── meter_asset_sync/                #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for MeterAsset)
│               ├── grid_topology_sync/              #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for GridTopology)
│               ├── service_order_sync/              #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for ServiceOrder)
│               ├── work_order_sync/                 #   adapter.py, _mapping.py, slice.py (SyncableEntityAdapterPort for WorkOrder)
│               ├── replay/                          #   workflow.py, activities/, processors/, contracts.py, wiring.py
│               ├── obis_catalog/                    #   commands.py, import_commands.py, queries.py, schemas.py, routes.py, slice.py
│               └── profile_read/                    #   workflow.py, activities.py, _executor.py, _publisher.py, commands.py, routes.py, ports.py, wiring.py, slice.py
│
├── apps/                                            # Independent Shopify-style apps (own <APP>_* config, .env.example & optional web/ UI)
│   ├── sample_saas/                                 # Reference tenancy-free SaaS module proving Layer-1 domain-agnosticism
│   └── gridtwin/                                    # Non-production Virtual Utility (10 systems, physics, scenarios, backfill, certification & Studio UI)
│       ├── .env.example                             # Self-contained GRIDTWIN_* config template (ESO *_FILE secrets supported)
│       ├── Dockerfile                               # Strictly non-prod 2-stage container (excluded from release-images.yml; rejects prod)
│       ├── load/k6/                                 # Grafana k6 load burst & 99.9% uptime soak scripts (local/ci/prod profiles)
│       ├── chaos/toxiproxy/                         # Declarative Toxiproxy TCP fault proxies (PG16, Redpanda, RustFS)
│       ├── src/gridtwin/{domain,physics,world,chaos,scenarios,backfill,systems,control,replay_gate,benchmarks,certification}/
│       ├── tests/
│       │   ├── fixtures/temporal_histories/         # Append-only golden Temporal replay history fixtures
│       │   └── gridtwin_tests/{unit,integration,e2e}/ # 1:1 src/ mirror
│       └── web/                                     # @integrena/gridtwin-web (:5175, React 19 + @integrena/ui AppShell & theme.css)
│
├── conftest.py                                      # Root pytest config registering deterministic Hypothesis ci/nightly profiles
├── migrations/                                      # Repo-root Utility Cell Alembic Composition Root
├── scripts/
│   └── check_coverage.py                            # Per-package coverage enforcer (>=90% pure domain, >=80% all other packages)
│
├── docker/
│   ├── Dockerfile.runtime                           # Base Python 3.13 worker & migrator OCI image
│   ├── Dockerfile.api                               # Pre-built pure HTTP FastAPI Ops API image (producer-only pubsub; excludes workflows/worker/sftp/olap/gridtwin)
│   ├── Dockerfile.web                               # Pre-built static Nginx Ops UI image
│   └── docker-compose.local.yml                     # Postgres 16 + Temporal + Redpanda + RustFS + Polaris + ClickHouse + OpenObserve
│
├── .env.example                                     # Single Source of Truth local & CI environment config
├── pyproject.toml                                   # uv workspace root + ruff + mypy --strict + pytest config
├── pnpm-workspace.yaml                              # pnpm workspace for core/ui, core/services/web & apps/gridtwin/web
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

1. **Zero Circular Imports (`tach.toml`):** `core/platform/*` (100% industry- & app-agnostic capabilities) → `connectors/*` (external app & protocol drivers, zero `solutions/*` imports) → `solutions/energy/{domain,mappers,data,use_cases}` → `{core/services/api, core/services/worker}`. Never import upward; `core/platform/*` and `core/services/{api,worker}` MUST NEVER import `solutions/*`, API routes MUST NEVER import worker/mappers/workflow modules, and `energy.domain.vee` MUST NEVER depend on `connectors.runtime` or `storage.adapters`.
2. **Co-Located Vertical Slices & CQRS DTOs:** Every vertical business use case lives under `solutions/energy/src/energy/use_cases/<slice>/` with a 0-byte `__init__.py` (preserving API/Worker container isolation) and co-located `contracts.py`, `workflow.py`, `activities/`, `routes.py`, and `wiring.py` — zero sibling use-case cross-imports and zero platform plumbing files (`worker.py`, `correlation.py`, `manifest_loader.py`, `gateways/`).
3. **Zero Utility-Specific Hardcoding in `integrena`:** Custom SAP Z-tables, customer-specific tariff schedules, and customer sample meter data belong **strictly** inside `utility-<customer>`, never in `integrena`.
4. **Clean Branch-Head Alembic Migrations:** Platform tables live in repo-root `migrations/versions/` (`platform_0001`, `platform_0002`, ...) and solution tables live in `solutions/<vertical>/src/<vertical>/data/migrations/` (`energy_0001`, ...), composed automatically via `runtime.migrate` from `ModuleManifest.migrations_dir`.
5. **Single Image per Utility, Multiple Entrypoints:** `utility-<customer>/Dockerfile` builds **one** immutable Cosign-signed OCI image per release, deployed as physically isolated Kubernetes Deployments via distinct command entrypoints (`outage_burst_worker`, `ami_bulk_worker`, `command_erp_worker`).
