---
name: testing
description: Enterprise QA & Testing Engineer for Integrena — enforces TDD (Red-Green-Refactor), 5-layer Hexagonal Energy testing pyramid, 1:1 Option A test taxonomy, anti-GOD-test SRP file/function discipline, DST/OBIS pure unit tests, Temporal time-skipping & Replayer gates, Postgres SAVEPOINT narrow integration tests, Vitest UI tests, and 10M-meter scale benchmarks.
---

# Integrena QA & Testing Playbook

All global laws in `.agents/AGENTS.md` apply automatically. Tests are first-class architecture: never write monolithic god test files, brittle mock-heavy unit tests, legacy mismatched test trees, or conjoined multi-invariant test functions.

## Mandatory 5-Layer Hexagonal Testing Pyramid

1. **Layer 1 — Pure Domain, Policy, Validation & Helper Unit Tests (Zero Mocks — Base of Pyramid):**
   - Test `Result[T, E]`, IEC 62056 OBIS parsing, DST Spring-Forward (23h / 92 intervals), DST Fall-Back (25h / 100 intervals & ambiguous offset quarantine), CT/PT multipliers, solar bi-directional vs. negative consumption, 5/6-digit rollovers, PII maskers, SSRF/CIDR validators, `PlatformEntityCatalogService` / `EntityTableSpec`, and `remediation_hint` completeness directly with real inputs — **zero mocks**.
   - Maintain automated AST architectural guards (`solutions/energy/tests/energy_tests/unit/architecture/test_architecture_*.py` and `test_plugin_isolation_guards.py`) proving zero cloud SDK imports, zero stdlib `logging`, strict 3-Root Option A purity (zero vertical symbols/registries in `core/platform` & `core/services`, zero dead pre-V0 fields in `runtime`, exact 4-folder `solutions/energy/src/energy/` and 1:1 `tests/` taxonomy whitelists, `connectors/` manifest purity), `tach.toml` DAG compliance, API/Worker container isolation (`Dockerfile.api` & `Dockerfile.runtime`), and pure `energy.domain.models`.
2. **Layer 2 — Contract & Golden-File Adapter Tests:**
   - Validate Polars/PyArrow HES parsers against anonymized Landis CMEP, Itron MultiSpeak XML, ZONOS OBIS JSON, and Siemens EnergyIP fixtures.
   - Validate HTTP/Zod wire schemas, FastAPI OpenAPI route-surface parity (`(method, path, tags, operationId)`), static-before-parameterized route precedence, and fail-closed platform-only API/Worker boot contracts (`INTEGRENA_ENABLED_MODULES=''`).
3. **Layer 3 — Temporal Time-Skipping & `Replayer` Determinism Gates:**
   - Use `WorkflowEnvironment.start_time_skipping()` to test multi-hour SLA timeouts, continue-as-new, cancellation, and per-HES Child Workflows in milliseconds.
   - Run `gridtwin.replay_gate.cli` (`temporalio.worker.Replayer`) against all archived workflow histories in CI to guarantee zero `NonDeterminismError` regressions.
4. **Layer 4 — Narrow Integration Tests (Real Local PostgreSQL + Nested `SAVEPOINT`s):**
   - Test SQLAlchemy repositories, CQRS query ports, and end-to-end API/store flows against real local PostgreSQL 16 inside nested `SAVEPOINT` rollbacks (`connection.begin_nested()` / `join_transaction_mode="create_savepoint"`), Redpanda, RustFS, Polaris Iceberg REST, and optional ClickHouse.
   - Zero physical writes left behind, zero `DELETE` cleanup workarounds, and zero dependence on global `seed.py` state — every fixture is self-contained.
5. **Layer 5 — Scale, Outage Burst & Frontend Behavior Verification:**
   - Run `apps/gridtwin/src/gridtwin/benchmarks` proving 10M-meter / 1B-interval throughput (`< 2 GB` RAM/pod) and `< 5s` Outage Burst SLA during simultaneous historical backfill.
   - Test React UI user-visible flows, form validation, error states, and capability gating in `vitest` using Testing Library accessible queries (`getByRole`, `getByLabelText`) — never brittle CSS selectors.
   - Align per-phase negative/failure tests (`R-*`, `K-*`, `P-*`, `S-*`, `T-*`, `A-*`, `E-*`, `O-*`) with the `reliability-engineer` playbook, which owns live all-use-case GridTwin E2E runs, mid-flight chaos kill-switches, `EXPLAIN (ANALYZE, BUFFERS)` plan checks, and soak/stress certification.

## Strict Test Architecture & Anti-GOD-Test Rules

- **1:1 Option A Test Taxonomy (Zero Dual Taxonomy):** Organize solution tests strictly to mirror `src/`:
  - `solutions/energy/tests/energy_tests/unit/{architecture,domain,mappers,data,use_cases/{dispatchers,http_api,workflows}}`
  - `solutions/energy/tests/energy_tests/integration/{data,use_cases/workflows}`
  Never introduce legacy `entities/`, `gateways/`, `api/`, `worker/`, `workflows/`, `models/`, or `vee/` top-level test directories.
- **Red-Green-Refactor:** Write failing tests first, implement cleanly to pass, then refactor.
- **Anti-GOD-Test File Discipline:** Keep every test file focused on **1 domain, module, or router** (cap by **Single Responsibility**, not arbitrary line counts). Never bundle unrelated domains into one test file.
- **SRP Test Function Naming (Review-Enforced):** Each test function verifies **one focused behavioral invariant**. Never write conjoined `_and_` test function names — split multi-invariant tests into separate functions.
- **Zero Mocks & Zero Monkeypatching:** Never use `MagicMock`, `AsyncMock`, `unittest.mock.patch`, or `monkeypatch` to reach inside module internals or bypass types. Test pure domain/helpers directly, inject **typed in-memory Port Fakes** implementing the real `Protocol` via Constructor DI (plus `httpx.MockTransport` for outbound HTTP and `RuntimeSettings.from_env({...})` for config), and test repositories/workflows against real local PostgreSQL (`SAVEPOINT` rollbacks) and Temporal.
- **Deterministic Clocks (Zero Wall-Clock Flakes):** Inject deterministic `clock: Callable[[], datetime]` fixtures and Temporal time-skipping — never use `time.sleep` or wall-clock waits in unit tests.
- **Behavioral Assertions Over Call Counts:** Assert state transitions, returned `Result` values, persisted rows, emitted audit/domain events, or rendered UI — never write hollow `mock.assert_called_once()` coverage padding.
- **Strict Test/Prod Separation:** Production code MUST never import test tools or branch on `if env == "test":`; fakes live strictly in `tests/` or `testing/`. Use `__test__ = False` on production classes whose names start with `Test*` (e.g. `TestConnectionUseCase`).
- **Zero Warnings & Full Coverage:** Run `uv run pytest -p no:tach -W error::ResourceWarning --cov --cov-report=json:coverage.json` and `uv run python scripts/check_coverage.py` (all 42 package thresholds green).
