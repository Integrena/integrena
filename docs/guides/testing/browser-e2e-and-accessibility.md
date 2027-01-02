# Browser E2E & WCAG 2.1 AA Accessibility Testing (Layer 7)

**Parent Index:** [Testing & Certification Guides](./README.md)

Integrena uses deterministic **`Playwright` (`@playwright/test`) + `@axe-core/playwright`** (zero LLM dependencies, 100% offline/air-gap safe) in `core/services/web/e2e/`.

---

## 1. Suite Structure

| File | Responsibility |
| :--- | :--- |
| `core/services/web/playwright.config.ts` | Chromium (`1440×900`), trace/screenshot capture on failure, base URL (`INTEGRENA_E2E_BASE_URL`, default `http://localhost:5173`) |
| `core/services/web/e2e/fixtures/cockpit-auth.ts` | Real Keycloak OIDC PKCE login helper (`signInAs`), `attachZeroErrorGuard` (`0` console errors, `0` uncaught page errors, `0` 5xx API calls), and `assertWcag21AA` (`0` critical/serious `@axe-core/playwright` violations) |
| `core/services/web/e2e/auth-rbac.spec.ts` | Fail-closed unauthenticated email sign-in screen + 4-Layer RBAC UI isolation (`viewer@utility.local` cannot see `Audit Log`; `admin@utility.local` accesses `/audit-log`) |
| `core/services/web/e2e/cockpit-flows-a11y.spec.ts` | Live traversal across `/`, `/connections`, `/workflows`, `/lineage` (`LG-4200001` measured `< 2s` SLA), `/quarantine`, and `/notifications` with WCAG 2.1 AA checks on every page |

---

## 2. Running Locally

```bash
# One-time Chromium binary install
pnpm --filter @integrena/web exec playwright install chromium

# Execute against running local Cockpit (pnpm dev)
pnpm certify:web

# Target a staging cell URL
INTEGRENA_E2E_BASE_URL=https://cockpit.staging.utility.local pnpm certify:web
```

---

## 3. Debugging Failures

When a Playwright test fails, traces and screenshots are saved under `core/services/web/test-results/`:

```bash
pnpm --filter @integrena/web exec playwright show-trace test-results/<run-dir>/trace.zip
```
