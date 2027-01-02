# Unit, Property Fuzzing & Open-Closed Contract Testing (Layers 1–3)

**Parent Index:** [Testing & Certification Guides](./README.md)

This guide covers fast, deterministic, zero-Docker tests that run on every PR and protect **Layer-1 Platform**, **Connectors**, and **Vertical Solutions** against regressions in current and future code.

---

## 1. Test Pyramid Rules & Hygiene

- **1:1 Mirror Taxonomy:** Every `src/` module mirrors into `tests/` (`unit/{architecture,domain,mappers,data,use_cases}`, `integration/{data,use_cases}`).
- **Zero Mocking of Pure Logic:** `MagicMock`, `AsyncMock`, `unittest.mock.patch`, and `monkeypatch` are forbidden. Use pure inputs and typed in-memory ports.
- **SRP Naming:** One concern per test file (`<= 350` LOC) and zero conjoined `_and_` test function or file names (enforced by `test_architecture_v8_guards.py`).
- **Resource Hygiene:** Always run with `-W error::ResourceWarning` so leaked file handles, sockets, or DB pools fail immediately.

---

## 2. Property-Based Fuzzing (`Hypothesis`)

Root [conftest.py](../../../conftest.py) registers two deterministic `Hypothesis` profiles:

| Profile | Activation | Examples / Invariant | When It Runs |
| :--- | :--- | :---: | :--- |
| `ci` *(default)* | Default / `HYPOTHESIS_PROFILE=ci` | `75` (`derandomize=True`) | Every PR (`ci.yml`) |
| `nightly` | `HYPOTHESIS_PROFILE=nightly` | `400` | Pre-release & deep fuzz (`release-certification.yml`) |

**Covered Property Suites:**
- `core/platform/security/tests/unit/test_security_properties.py` — HMAC-SHA256 roundtrip/tamper, AES-GCM roundtrip/mismatch, bearer scrubbing, strict SSRF private/loopback/metadata IP blocking.
- `core/platform/seedwork/tests/unit/test_validation_properties.py` — UTC normalization & naive rejection, canonical JSON SHA-256 order invariance, timeout clamping, retry caps, prefixed IDs.
- `solutions/energy/tests/energy_tests/unit/domain/test_obis_vee_properties.py` — 6-octet IEC 62056 OBIS roundtrip/range bounds, 4–7 digit register rollover deltas, DST Spring-Forward (92 intervals) & Fall-Back (100 intervals) across 2020–2035.

```bash
HYPOTHESIS_PROFILE=nightly uv run pytest -W error::ResourceWarning \
  core/platform/security/tests/unit/test_security_properties.py \
  core/platform/seedwork/tests/unit/test_validation_properties.py \
  solutions/energy/tests/energy_tests/unit/domain/test_obis_vee_properties.py
```

---

## 3. OpenAPI Schema & Role Fuzzing (`Schemathesis`)

`core/services/api/tests/api_tests/test_openapi_schemathesis_contract.py` loads the live FastAPI ASGI schema via `schemathesis.openapi.from_asgi("/openapi.json", app)` and proves:
1. Unauthenticated requests fail closed (`401`/`403`) on all protected routes.
2. Unwired AuthZ dependencies fail closed (`503`).
3. Authenticated `GET` routes conform to OpenAPI schemas across all roles (`admin`, `operator`, `viewer`, `auditor`).
4. Hypothesis-generated query fuzzing via `op.as_strategy()` triggers **zero HTTP 500s** across every `GET` endpoint.

---

## 4. Open-Closed Contracts (Current & Future Plugins)

Whenever a new Connector, Solution module, or Temporal Workflow is added, these auto-discovering suites validate it automatically without editing test lists:

| Contract Suite | Location | What It Auto-Validates |
| :--- | :--- | :--- |
| **Connector Manifests** | `connectors/tests/connectors_tests/unit/test_connector_manifest_contracts.py` | Registry roundtrip, valid protocols/auth/entities, zero heavy SDKs (`httpx`, `polars`, `lxml`, `confluent_kafka`) in `manifest.py` |
| **Workflow Catalog & Replay Coverage** | `core/platform/temporal/src/temporal/testing_contracts.py` + `solutions/energy/tests/energy_tests/unit/use_cases/workflows/test_workflow_contracts.py` | Every `@workflow.defn` has `@workflow_tier`, valid activities, and a valid structured JSON golden history file |
| **Multi-Solution Coexistence** | `core/services/api/tests/api_tests/test_multi_solution_coexistence.py` | Multiple `ModuleManifest` modules boot cleanly together and reject duplicate entity keys fail-closed |
| **Golden Temporal Replayer Gate** | `gridtwin.replay_gate.cli --require-all-workflows` | Replays all **19/19** production workflow histories through `temporalio.worker.Replayer` for zero non-determinism |

---

## 5. Coverage Thresholds (`scripts/check_coverage.py`)

- **Pure Domain Packages** (`seedwork`, `authz-domain`, `energy-domain-models`, `gridtwin-domain`, etc.): **>= 90%** lines + branches.
- **All Other Platform, Connector, Solution & App Packages:** **>= 80%** lines + branches.
