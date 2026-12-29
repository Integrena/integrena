# Integrena Testing & Certification Guides

**Architecture Reference:** [Testing Strategy, Simulators & Scale Architecture](../../architecture/testing-simulation-and-scale.md)

Each guide in this folder owns **one single testing responsibility (SRP)** so engineers, QA, and SREs can jump directly to the exact layer and commands they need.

---

## Guide Directory (SRP Index)

| Guide | Pyramid Layer | Owns |
| :--- | :---: | :--- |
| [Unit, Property & Contract Testing](./unit-property-and-contracts.md) | Layers 1–3 | Pure domain TDD, `Hypothesis` fuzzing, `Schemathesis` OpenAPI fuzzing, Open-Closed Connector & Workflow contracts, Temporal Replayer gate, coverage rules |
| [Live Flows & Infrastructure Certification](./live-flows-and-infra-certification.md) | Layers 4–5 | PG16 `EXPLAIN (ANALYZE, BUFFERS)` gates, live Redpanda & RustFS Bronze contracts, `smoke` / `full` / `exhaustive` (21/21 workflows & pipelines) certification |
| [Load, Chaos & Multi-Day Endurance](./load-chaos-and-endurance.md) | Layer 6 | Grafana `k6` (`99.9%` uptime burst & soak), `Toxiproxy` + GridTwin 7-category chaos, and continuous 24h–7d+ endurance watchdog |
| [Browser E2E & Accessibility](./browser-e2e-and-accessibility.md) | Layer 7 | `Playwright` + `@axe-core/playwright` OIDC login, 4-Layer RBAC UI guardrails, `<2s` Lineage UI verification, WCAG 2.1 AA enforcement |
| [CI, Nightly & Release Gates](./ci-and-release-gates.md) | All Layers | Automated PR (`ci.yml`), Nightly (`e2e-certification.yml`), Release (`release-certification.yml`), Weekly Security (`security-audit.yml`), and Staging endurance cadences |
| [Local Manual Testing Guide](../local-manual-testing-guide.md) | Local Dev | Interactive local Utility Cell setup, Keycloak login credentials, and manual cockpit walkthrough |

---

## Quick Command Matrix

```bash
# Layers 1–3: Fast PR Quality & Contract Gates
pnpm run check                 # ruff, semgrep, mypy, tach, pytest+coverage, web lint/type/test/build
uv run python -m gridtwin.replay_gate.cli --history-dir apps/gridtwin/tests/fixtures/temporal_histories --require-all-workflows

# Layers 4–5: Real Infrastructure & Live Workflow Certification
pnpm certify:infra             # PG16 EXPLAIN (5 hot tables) + live Redpanda + live RustFS WORM
pnpm certify:smoke             # Fast live sanity check across core flows (~8s)
pnpm certify:flows             # Full 6-category live E2E + Bulk AMI bulkhead (~12s)
pnpm certify:exhaustive        # All 21/21 workflows & pipelines live (19 Temporal + 2 real-time streams)

# Layer 6: Load, 99.9% Uptime Soak, Chaos & Multi-Day Endurance
pnpm infra:up:testing          # Start optional Toxiproxy container (--profile testing)
pnpm certify:chaos             # 7-category Break-Every-Tool chaos (Toxiproxy PG16/S3 + GridTwin CIS/OMS)
pnpm certify:load              # Grafana k6 signed webhook burst + authenticated catalog storm
pnpm certify:soak              # Grafana k6 99.9% uptime mixed-traffic soak
pnpm certify:endurance --duration-hours 72 --interval-seconds 300 --jsonl-log /tmp/endurance.jsonl

# Layer 7: Browser E2E & WCAG 2.1 AA Accessibility
pnpm certify:web               # Playwright Chromium + @axe-core/playwright across Cockpit routes
```
