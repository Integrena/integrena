# Integrena Documentation

Single source of truth for **Integrena Platform**, **Domain Architecture**, **Product Strategy**, **Developer Guides**, and **Industry Solutions**.

> **DevOps, Cloud, Kubernetes, Security & Observability Docs** live alongside their Helm charts and OpenTofu modules in the sibling repository: **[`Integrena/infra/docs/`](https://github.com/Integrena/infra/tree/development/docs)**.

---

## Directory Taxonomy

| Folder | Purpose |
|---|---|
| [`architecture/`](./architecture/) | Platform-wide system design, domain/data models, orchestration, protocols, API/UI, and multi-tenancy |
| [`strategy/`](./strategy/) | Product roadmap, declarative UI direction, and AI governance/copilot strategy |
| [`guides/`](./guides/) | Hands-on developer, QA, and local verification guides |
| [`solutions/`](./solutions/) | Industry-isolated specs mirroring `solutions/*` (`use-cases/`, integration specs, `vendors/`) |
| [`adr/`](./adr/) | Architecture Decision Records (chronological, immutable once accepted) |

---

## Recommended Reading Paths

### New Architect / Tech Lead
1. [Master Architecture Plan](./architecture/master-architecture-plan.md)
2. [Repo Topology & Packaging](./architecture/repo-topology-and-packaging.md)
3. [Detailed Repo Structure](./architecture/detailed-repo-structure.md)
4. [Shared Single / Multi-Tenant Architecture](./architecture/shared-single-multi-tenant-architecture.md)
5. [Utility Cell Security & Isolation (`Integrena/infra`)](https://github.com/Integrena/infra/blob/development/docs/architecture/utility-cell-security-and-isolation.md)

### Backend & Data Engineer
1. [Canonical Domain & Medallion Data Architecture](./architecture/canonical-domain-and-medallion.md)
2. [AMI Columnar Engine & VEE Quarantine](./architecture/ami-columnar-engine-and-vee.md)
3. [Temporal Orchestration & Kafka Bulkheads](./architecture/temporal-and-kafka-bulkheads.md)
4. [Connectors & Utility Protocols](./architecture/connectors-and-protocols.md)
5. [Transactional Sync, Support & Reuse Map](./architecture/transactional-sync-and-reuse.md)
6. [Testing, Simulation & Scale Verification](./architecture/testing-simulation-and-scale.md)

### Frontend / Operations Cockpit Engineer
1. [Operations Cockpit & API](./architecture/operations-cockpit-and-api.md)
2. [Local Manual Testing Guide](./guides/local-manual-testing-guide.md)
3. [Browser E2E & WCAG 2.1 AA Guide](./guides/testing/browser-e2e-and-accessibility.md)

### QA, Testing & Reliability Engineer
1. [Testing & Certification Guides Index (SRP)](./guides/testing/README.md)
2. [Unit, Property & Contract Testing](./guides/testing/unit-property-and-contracts.md)
3. [Live Flows & Infrastructure Certification (21/21)](./guides/testing/live-flows-and-infra-certification.md)
4. [Load, Chaos & Multi-Day Endurance](./guides/testing/load-chaos-and-endurance.md)
5. [CI, Nightly & Release Gates](./guides/testing/ci-and-release-gates.md)

### Energy Sector SME / Integration Engineer
1. [Real-Time Outage Detection & OMS Delivery](./solutions/energy/use-cases/outage-detection-and-oms.md)
2. [Remote Meter Disconnection](./solutions/energy/use-cases/remote-meter-disconnection.md)
3. [HES On-Demand Profile Read Suite](./solutions/energy/hes-on-demand-profile-read/README.md)
4. [ZONOS Vendor Reference Schemas](./solutions/energy/vendors/zonos/db-read-profile-schema.txt)

### Product & AI Strategy
1. [Product Strategy: Declarative UI & Multi-Sector Roadmap](./strategy/product-strategy-declarative-ui.md)
2. [AI Coding Context & Governance](./strategy/ai-coding-context-and-governance.md)
3. [Enterprise AI Platform & Copilot Strategy](./strategy/enterprise-ai-and-copilot-strategy.md)

### DevOps / SRE / Cloud Infrastructure
1. [Integrena CI/CD Architecture](./architecture/cicd-architecture.md)
2. See **[`Integrena/infra/docs/`](https://github.com/Integrena/infra/tree/development/docs)** for:
   - Organization CI/CD Standard (`docs/architecture/cicd-standard.md`)
   - Utility Cell Security & Isolation
   - Cloud-Agnostic & On-Prem Deployment Architecture
   - Utility Tiers, Sizing & OCI Cost Model

---

## Documentation Conventions
- **Folder & file names:** lowercase `kebab-case`; no numeric prefixes on folders or reference docs.
- **Numeric prefixes reserved for:** chronological records (`adr/0001-*.md`) and strictly sequential protocol chapters (`common/01-*.md`..`07-*.md`).
- **No duplicate copies or `.zip` archives:** git history is the archive; keep cross-repo docs linked rather than copied.
