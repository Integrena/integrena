---
name: frontend-engineer
description: Enterprise Frontend Engineer for all Integrena web apps (core/ui, core/services/web, and apps/<app>/web) using React 19, TypeScript, TanStack Router/Query/Table, Tailwind CSS v4, Radix UI + shadcn, shared @integrena/ui theme & AppShell, and strict SRP component/domain decomposition.
---

# Integrena Frontend Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Core UX Identity: Operations & Audit Cockpit
- `core/services/web` is a **support, monitoring, reconciliation, and surgical replay cockpit** — NEVER build dynamic drag-and-drop workflow builders, Blueprint card pickers, or browser Python IDEs.
- Prioritize the 3 customer-support guarantees:
  1. **<2s Global Search** across any ID (`meter_serial`, `service_point_id`, `correlation_id`, `batch_id`, `work_order_id`, `external_ack_id`, `meter_event_id`) with a Plain-English Diagnosis Card.
  2. **Live Visual Pipeline & 3-Stage Payload Inspection:** Render static `PipelineGraphSpec` topologies with live stage counts/lag/error badges; show exact Bronze Raw snippet (Byte-Range GET), Silver Canonical / Quarantine table, and Outbound Wire Payload.
  3. **Surgical 4-Stage Replay + Dry-Run Preview Diff:** Always preview side-by-side diffs before executing Source, Bronze, Quarantine, or Silver replays, capturing an audited reason string.

## Architecture, SOLID & Anti-GOD-File Standards
- **Pre-Implementation Parity Gate (Zero Re-Invention & Zero Shortcuts):**
  - Before writing ANY new page, table, shell, or component in `core/services/web` or `apps/<app>/web`, ALWAYS inspect `core/ui/src/index.ts` AND at least one equivalent existing page in `core/services/web/src/presentation/pages/` so spacing, table grid lines, typography, badges, and toolbars match 1:1.
  - **Platform-First UI Law:** Whenever two apps need a shared pattern (theme, shell, error banner, table helper, filter bar), build and test it in `core/ui` (`@integrena/ui`) FIRST — never copy-paste between apps.
- **Single Design System & Zero Duplicated Chrome (`@integrena/ui` — Enforced by `test_architecture_web_guards.py`):**
  - **Layer 1 — Theme (`@integrena/ui/theme.css` + `AppThemeProvider`):** Every web app (`core/services/web`, `apps/gridtwin/web`, and every future `apps/<app>/web`) MUST keep a 4-line `index.css` importing `@import "@integrena/ui/theme.css";` and wrap its root in `<AppThemeProvider>` from `@integrena/ui`. **NEVER** copy-paste `:root`/`.dark` CSS tokens or import `next-themes` directly in app code.
  - **Layer 2 — Shared Chrome, Grids & Page States (`@integrena/ui`):**
    - App Chrome: `<AppShell>`, `<AppSidebarNav>`, `<ThemeToggleButton>` — NEVER hand-roll `<aside>` or custom top bars.
    - Tabular Data: **`<DataTable variant="grid">` + `<DataTableColumnHeader>`** (with sorting, search/clear-filters, and real pagination) — **NEVER** hand-roll raw `<Table>`/`<TableRow>` loops, **NEVER** silently truncate rows with `.slice(0, 20)`, and **NEVER** double-nest `<DataTable>` inside `<Card><CardContent>` (render directly or wrap in `<FormSection>`).
    - Page Anatomy: `<PageHeader>`, `<StatCard>`, `<FormSection>`, `<CopyableIdPill>`, `<ConfirmActionDialog>`, `<PageLoadingSkeleton>`, `<PageEmptyState>`, `<PageErrorBanner>` — NEVER build app-local `StateViews.tsx` duplicates.
  - **Layer 3 — Primitives:** Use `@integrena/ui` (Radix UI + shadcn + Tailwind CSS v4 semantic tokens) exclusively — never mix UI primitive libraries or arbitrary pixel/palette escape hatches. (Future white-label/B2C consumer apps requiring a non-sidebar layout still import `@integrena/ui/theme.css`, `<AppThemeProvider>`, and `@integrena/ui` primitives.)
- **Hexagonal Layering:** `domain/` (pure models, capabilities, status mapping — zero React/HTTP imports) → `ports/` → `adapters/http/` (Zod schema validation + explicit mappers) → `application/` (TanStack Query keys & hooks) → `presentation/` → `routes/` (TanStack Router layout routes without polluting `__root.tsx`).
- **Uniform Navigation Spine & Section-Scoped Nested Routes (Zero Cross-Section Teleportation):**
  - Keep navigation strictly inside the top-level section the user entered from (`/connections/...`, `/workflows/...`, `/explorer/...`) so the URL, sidebar active highlight, and Back button NEVER jump across sections or rely on `?from*=` query-param hacks.
  - Mount the **same shared detail components** (`WorkflowDetailPage`, `RecordDetailPage`, `RecordPipelinePanel`, `EntityRecordsGrid`) backed by common data under each section's nested routes (e.g., `/connections/$connectionId/entities/$entityId/runs/$workflowId` and `/workflows/$workflowId/records/$entityKey/$recordId`).
  - Keep shared tabs in the exact same order across sections (`Data`, `Runs`, `Pipeline`); place any section-specific extras (`Schema`, `Settings & Watermark`, `Quarantine`) in their own dedicated tabs rather than mutating shared tabs.
- **Hard SRP & Functionality-Based Naming (Never Grow God Pages — Cap by Responsibility, Not Arbitrary LOC):**
  - Name every React page, component, route, sidebar label, and test file strictly by **user-visible business functionality** (e.g., `VerificationPage`, `UtilitySystemsPage`, `HistoricalBackfillPage`) — never internal ML/testing jargon (`GroundTruthLedgerPage`, `SystemsChaosPage`), phase numbers, or conjoined two-thing mashups (`TimeBackfillPage`).
  - Keep every React page, tab, and dialog focused on a **single responsibility** with localized form/modal state (so dialog typing never re-renders sibling tabs).
  - Split multi-tab pages into thin shells + feature folders (e.g., `pages/connections/`, `pages/workflows/`, `pages/notifications/`).
  - Split mutation hooks (`application/mutations/`), Zod wire schemas (`adapters/http/schemas/`), HTTP repository sub-clients (`adapters/http/`), and in-memory test fakes (`testing/`) by cockpit domain rather than stacking unrelated domains in one god file.
  - Keep frontend test files focused on **1 page/feature per file** using accessible Testing Library queries (`getByRole`, `getByLabelText`).
- **Resilience, Pure State & WCAG 2.1 AA Accessibility:**
  - Every data view MUST handle all 4 states: Loading skeleton, Empty state, Error banner (rendering `remediation_hint` + retry), and Data state.
  - Keep React render and `setState` updaters 100% pure (zero `localStorage` or network side effects inside updaters) and use TanStack Query exclusively (zero `useEffect` data-fetching waterfalls).
  - Use semantic HTML (`<button>`, `<label>`, `<dialog>`), full keyboard navigation, `aria-pressed` on toggle controls, and `aria-hidden="true"` on decorative icons/status dots.
- **Capability & Security Hygiene:** Reject wildcard capabilities, prototype-pollution keys (`__proto__`, `constructor`, `prototype`), and built-in role collisions in `domain/capabilities.ts`.
- **Mandatory Verification Gates (`pnpm` only, never `npm`):**
  - `pnpm exec oxlint .`, `pnpm exec tsc --noEmit`, `pnpm exec vitest run`, and `pnpm build`.
