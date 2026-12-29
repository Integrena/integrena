# CI, Nightly & Release Certification Gates

**Parent Index:** [Testing & Certification Guides](./README.md)  
**CI/CD Architecture:** [Integrena CI/CD Architecture](../../architecture/cicd-architecture.md)

This guide maps every testing layer to its exact GitHub Actions workflow, schedule, and release-blocking status.

---

## 1. Automated Workflow Matrix

| Workflow | Trigger / Schedule | What Runs | Blocks |
| :--- | :--- | :--- | :--- |
| `.github/workflows/ci.yml` | Every PR & push to `development`/`main` | `actionlint`, `check_docs.py`, Trivy secret scan, `ruff`, `mypy --strict`, `tach`, `Semgrep`, full Python unit + `Hypothesis` (`ci`) + `Schemathesis` + PG16 `SAVEPOINT` & `EXPLAIN` gates + `check_coverage.py` + `19/19` Temporal Replayer gate, Web `oxlint`/`tsc`/`vitest`/`build`, Docker + Trivy CRITICAL scan | PR Merge |
| `.github/workflows/e2e-certification.yml` | Nightly `03:00 UTC` + `workflow_dispatch` | Boots real Docker Compose + Toxiproxy + live `pnpm dev`, runs `certify:infra`, `certify:flows`, `certify:chaos`, `certify:web` (`Playwright` + `@axe-core/playwright`), publishes Markdown scorecards to `GITHUB_STEP_SUMMARY` | Nightly Health / Regression Alert |
| `.github/workflows/release-certification.yml` | `workflow_dispatch` (`local`/`ci`/`prod` input) | `Hypothesis` (`nightly`, 400 examples) + `Schemathesis`, `certify:infra`, `certify:flows`, `certify:chaos`, and `k6_runner --suite all` (`webhook_burst`, `catalog_storm`, `mixed_soak_999` enforcing `>= 99.9%` uptime) | Production SemVer Release |
| `.github/workflows/security-audit.yml` | Weekly Sunday `02:00 UTC` + `workflow_dispatch` | Trivy fs & container CRITICAL CVE scan, `pnpm audit --audit-level=high`, and `pip-audit` over frozen runtime dependencies | Security Compliance |

---

## 2. Multi-Day Continuous Endurance (Beyond GitHub Actions)

Because GitHub Actions caps individual jobs at 6 hours and destroys runners between runs, **24h–7d+ continuous endurance testing** runs outside ephemeral CI runners:
- **Local Pre-Release Soak:** Run `pnpm certify:endurance --duration-hours 24 --interval-seconds 300 --jsonl-log /tmp/endurance.jsonl` against `pnpm infra:up && pnpm infra:up:testing && pnpm dev`.
- **Staging Utility Cell (Kubernetes):** Deploy `gridtwin` image as a non-production `Deployment` executing `python -m gridtwin.certification.endurance_watchdog --duration-hours 168 --interval-seconds 300 --chaos-every-n 12` and ship its structured logs/metrics to OpenObserve.
