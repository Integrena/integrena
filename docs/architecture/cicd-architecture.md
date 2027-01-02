# `Integrena/integrena` — CI/CD Architecture

> **Repository:** `Integrena/integrena` (Core Platform, Energy Solution, Operations Cockpit Web UI, Universal OCI Images)  
> **Governing Standard:** [`Integrena/infra/docs/architecture/cicd-standard.md`](https://github.com/Integrena/infra/blob/development/docs/architecture/cicd-standard.md)  
> **Single Required Branch-Protection Gate:** `quality-gates`

---

## 1. Workflow Inventory

| Workflow | Trigger | Purpose | Required Gate |
|---|---|---|---|
| `.github/workflows/ci.yml` | `pull_request`, `push` (`development`, `main`), `workflow_dispatch` | Unified change-gated Python, Web, Docker, Docs, Workflow & Secret verification | `quality-gates` |
| `.github/workflows/release-images.yml` | `push` tags `v*`, `workflow_dispatch` (`main`/`development`) | 3-stage zero-trust build, Trivy CRITICAL scan, immutable GHCR push with provenance + SBOM, Cosign OIDC sign & verify | Verifies passing `quality-gates` on target SHA |
| `.github/workflows/security-audit.yml` | Weekly Sunday 02:00 UTC, `workflow_dispatch` | Proactive CVE & secret drift scanning across filesystem, `pnpm`, and all 3 OCI images | Scheduled audit |
| `.github/dependabot.yml` | Weekly (grouped, max 5 open PRs) | Automated SHA-pinned GitHub Actions, `uv`, `npm`, and Docker base-image updates targeting `development` | Standard PR CI |

---

## 2. Unified CI Topology (`ci.yml`)

```mermaid
flowchart LR
    Event["PR / Push (dev, main)"] --> Changes["changes (5m, pull-requests:read)"]
    Changes -->|"ci_config"| AL["actionlint (5m)"]
    Changes -->|"docs or ci_config"| Docs["docs-check (5m)"]
    Changes -->|"any PR or push"| Secret["secret-scan via Trivy fs (5m)"]
    Changes -->|"python or ci_config"| PyVal["validate: ruff, mypy, tach, semgrep (10m)"]
    Changes -->|"python or ci_config"| PyTest["test-pyramid: PG16, pytest, cov, replay (15m)"]
    Changes -->|"web or ci_config"| Web["web-quality: hygiene, oxlint, tsc, vitest, build (10m)"]

    PyVal -->|"docker_py_matrix != []"| DocPy["docker-build-scan-python matrix: runtime | api (15m)"]
    Web -->|"docker_web == true"| DocWeb["docker-build-scan-web: web (15m)"]

    Changes --> Gate["quality-gates (5m, always)"]
    AL --> Gate
    Docs --> Gate
    Secret --> Gate
    PyVal --> Gate
    PyTest --> Gate
    Web --> Gate
    DocPy --> Gate
    DocWeb --> Gate
```

**Design Invariants:**
- **No workflow-level `paths:` filters:** Prevents GitHub branch protection from hanging on skipped workflows.
- **Self-edit fail-safe:** Editing `.github/workflows/**`, `.github/actions/**`, or `scripts/ci/**` sets `ci_config=true`, forcing every suite plus `actionlint` to run.
- **Parallel Docker execution:** `docker-build-scan-python` runs after `validate` (in parallel with `test-pyramid`), while `docker-build-scan-web` runs after `web-quality`, avoiding cross-stack blocking.
- **Dynamic matrix guard:** `docker-build-scan-python` enforces `needs.changes.outputs.docker_py_matrix != '[]'` so empty JSON matrices never fail GitHub Actions.
- **Single-source tooling:** Node.js version comes from `.node-version` (`22`), `pnpm` version comes from `package.json` (`packageManager`), and Python uses `astral-sh/setup-uv` (`0.11.24`, cached).

---

## 3. Path-Filter Matrix (`ci.yml`)

Every path filter is derived directly from `docker/Dockerfile.runtime`, `docker/Dockerfile.api`, `docker/Dockerfile.web`, `pyproject.toml`, and `package.json`:

| Filter Output | Triggering Paths | Jobs Enabled |
|---|---|---|
| `ci_config` | `.github/workflows/ci.yml`, `.github/actions/**`, `scripts/ci/**` | Forces ALL jobs `true` + `actionlint` |
| `docs` | `docs/**`, `*.md`, `**/README.md` | `docs-check` |
| `python` | `pyproject.toml`, `uv.lock`, `tach.toml`, `.env.example`, `.semgrep/**`, `core/platform/**`, `core/connectors/**`, `core/control-plane/**`, `core/services/api/**`, `core/services/worker/**`, `solutions/**`, `apps/gridtwin/**`, `migrations/**`, `scripts/**`, `apps/**` | `validate`, `test-pyramid` |
| `web` | `package.json`, `pnpm-lock.yaml`, `pnpm-workspace.yaml`, `turbo.json`, `.node-version`, `.env.example`, `core/ui/**`, `core/services/web/**`, `core/services/api/package.json`, `core/services/worker/package.json`, `apps/gridtwin/package.json` | `web-quality` |
| `docker_runtime` | `docker/Dockerfile.runtime`, `.dockerignore`, `pyproject.toml`, `uv.lock`, `core/platform/**`, `core/connectors/**`, `core/control-plane/**`, `core/services/worker/**`, `solutions/**`, `migrations/**`, `apps/sample_saas/pyproject.toml`, `core/services/api/pyproject.toml`, `apps/gridtwin/pyproject.toml` | Adds `integrena-runtime` to `docker_py_matrix` |
| `docker_api` | `docker/Dockerfile.api`, `.dockerignore`, `pyproject.toml`, `uv.lock`, `core/platform/**`, `core/connectors/**`, `solutions/energy/**`, `core/services/api/**`, `**/pyproject.toml` | Adds `integrena-api` to `docker_py_matrix` |
| `docker_web` | `docker/Dockerfile.web`, `docker/nginx.web.conf`, `docker/nginx-security-headers.conf`, `.dockerignore`, plus all `web` paths | `docker-build-scan-web` |

On `push` (`development`, `main`) or `workflow_dispatch`, every filter evaluates to `true` and both Python images are built and Trivy-scanned.

---

## 4. Repo-Local Composite Actions & Scripts

| Path | Responsibility |
|---|---|
| `.github/actions/docs-check/action.yml` | Runs `scripts/ci/check_docs.py` (relative Markdown link and `docs/` hygiene validation) |
| `.github/actions/actionlint/action.yml` | Installs inline-SHA-256-verified `actionlint` and validates `.github/workflows/` |
| `scripts/ci/check_docs.py` | Zero-dependency Python validator covered by unit tests in `scripts/tests/test_check_docs.py` |

---

## 5. Latency Targets

| PR Class | Jobs Executed | Target Wall Time |
|---|---|---|
| Docs-only PR (`docs/**`, `*.md`) | `changes` -> `docs-check` + `secret-scan` -> `quality-gates` | `<= 25s` |
| Web-only PR (`core/services/web/**`) | `changes` -> `web-quality` + `secret-scan` -> `docker-build-scan-web` -> `quality-gates` | `<= 2m` |
| Python-only PR (`solutions/energy/**`) | `changes` -> `validate` + `test-pyramid` + `secret-scan` + parallel `docker-build-scan-python` -> `quality-gates` | `<= 3m 30s` |
| Workflow/CI PR (`.github/workflows/ci.yml`) | All suites + `actionlint` -> `quality-gates` | `<= 4m` |
