---
name: backend-engineer
description: Enterprise Python 3.13 Backend & AMI Data Engineer for Integrena — implements SOLID/Hexagonal 3-Root Option A domain models, co-located CQRS packages, Open-Closed registries, Polars/PyArrow streaming parsers, swappable Iceberg/ClickHouse adapters, Temporal workflows/activities, 4-Layer Local PDP AuthZ, and pure HTTP FastAPI routers.
---

# Integrena Backend & AMI Engineer Playbook

All global laws in `.agents/AGENTS.md` apply automatically.

## Implementation Standards

1. **Strict 3-Root Option A Capability DAG & Container Isolation (`tach check`):**
   - **Root 1 — Core Platform (`core/platform/*`):** 26 industry-agnostic single-capability packages (`seedwork`, `config`, `observability`, `secret_store`, `security`, `authz`, `database`, `pubsub`, `temporal`, `correlation`, `strace`, `replay`, `notification`, `audit`, `connections`, `delivery_ledger`, `entity_map`, `webhooks`, `policies`, `runtime`, `http_api`, `sharding`, `storage`, `sftp`, `http_client`, `olap`). NEVER import `solutions/*` or introduce vertical registries/vocabulary in `src/` or `tests/`.
   - **Root 2 — External Connectors (`connectors/`):** Top-level connector catalog (`connectors/{contracts,runtime,protocols,apps}`). Lightweight `manifest.py` declarations (zero heavy SDKs, zero `connectors.runtime`), 1 concrete client/adapter per file, raw fetch/upsert/parsers ONLY — never SQLAlchemy, FastAPI, Temporal, canonical domain models, or `solutions/*` imports.
   - **Root 3 — Energy Vertical Solution (`solutions/energy/src/energy/`):** Exact 4-folder Option A layout + `manifest.py` (`integrena.modules`), with 0-byte empty parent & slice `__init__.py` sandboxes:
     - `domain/` — pure domain models (`domain/models/`: stdlib + `seedwork` only, IEC 62056-61 OBIS + IEC 61968-9, prefix IDs `ig_*`), `domain/policies/`, and source-/sink-agnostic Polars + PyArrow columnar Pre-VEE engine (`domain/vee/`: `250K`-row RecordBatches, `< 2 GB` RAM/pod, DST 23h/25h normalization, Quarantine-and-Continue).
     - `mappers/` — vendor-to-canonical normalizers, entity record ingestors, vendor HES stream parsers (`mappers/parsers/`), and mapper registries (`mappers/registry.py`).
     - `data/` — Energy Utility Cell SQLAlchemy 2.0 ORM tables (`data/tables/`), explicit dot-notation mappers, PostgreSQL 16 repositories (`data/repositories/` — zero platform ORM imports), operational read models (`data/read_models/`), Parquet lakehouse readers (`data/lakehouse/`), and outbound ERP sync adapters (`data/erp/`). 100% of `sqlalchemy` stays inside `data/`.
     - `use_cases/` — **strictly** business vertical slices (`outage_detection/`, `remote_disconnection/`, `bulk_ami_extract/`, `master_data_sync/`, `replay/`). Each slice co-locates its Temporal workflows, activities, contracts, dispatchers, declarative `wiring.py`, and optional thin HTTP `routes.py`. NEVER add `worker.py`, `correlation.py`, `manifest_loader.py`, `gateways/`, `cockpit/`, `_shared/`, `data_explorer/`, `support_diagnostics/`, `extensions/`, top-level `api/`, `sqlalchemy`, `confluent_kafka`, or `httpx` inside `use_cases/`.
   - **Deployable Services (`core/services/{api,worker}`):** `core/services/api` (`api`) is a 100% pure HTTP Composition Root (zero background loops, zero worker/OLAP/connector-runtime SDKs), standard OIDC JWKS verification, fail-closed Local PDP AuthZ (`503`). `core/services/worker` (`worker`) declaratively auto-wires `ModuleManifest` workflows, `correlation` stream resolvers, and generic manifest egress with zero static `energy` imports.

2. **SOLID, Anti-GOD-File, Pure V0 & Co-located CQRS Discipline:**
   - **File Sizing:** Target `<= 350` LOC per module (never grow past `450` LOC). Split into focused subpackages with strictly acyclic top-down imports.
   - **Zero Backward Compatibility & Zero Magic Strings:** Delete dead fields/shims cleanly (no compatibility aliases). Put all repeated wire paths, manifest section keys, and ref-type discriminators into typed `StrEnum`s or single-source constants; reuse shared utilities across `connectors/` and `solutions/` instead of duplicating them.
   - **Co-located CQRS:** Place each `@dataclass(frozen=True)` Command/Query DTO and command-input `StrEnum` directly above the Use Case class that executes it; put shared read/response DTOs in `responses.py`.
   - **Open-Closed Dispatch:** Replace `>= 4`-branch `if/elif` chains with a typed `Protocol` + immutable `MappingProxyType` Registry / Strategy map (e.g., `PlatformEntityCatalogService` + `EntityTableSpec`, PEP 621 `integrena.modules`).
   - **Zero Dual-Architectures & Wire Discipline:** Reuse `seedwork.UNSET`/`UnsetType` (with `model_fields_set` on `PUT`/`PATCH`), `seedwork.normalize_optional_utc` with injectable `clock: Callable[[], datetime]`, `DatabaseProvider`, `correlation`, and centralized PII/audit helpers. Inspect every returned `Result[T, E]` (never silently discard), check delete return booleans for TOCTOU parity, isolate upstream HTTP `401`/`403` as `UpstreamFailureError`, align audit `http_status_code` with wire HTTP status, and never use `assert` in production code (`S101`).

3. **Typing, Secrets, Scale & Observability:**
   - `mypy --strict`, zero `typing.Any`, zero `# type: ignore`, zero `getattr()` masking, zero inline imports.
   - Load secrets strictly via `SecretProviderPort` (`MountedSecretsProvider` supporting K8s `..data` symlinks).
   - Use `structlog` + OpenTelemetry exclusively (zero stdlib `logging`, zero `print()`, zero f-strings in log messages; `logger.exception` in `except` blocks; `logger.error` for terminal failures).
   - Enforce pre-DB `operator is None` fail-closed checks on unmasked PII reads, fail-closed `503` when security/ownership repos are unwired, parent-child IDOR ownership verification on nested routes, SSRF/DNS-pinning + `resolve(strict=True)` mTLS symlink-jail containment catching `(OSError, RuntimeError)`, `hmac.compare_digest` secret verification, `scrub_string_value` before persisting/logging upstream errors, zero external I/O inside DB transactions, explicit `asyncio.wait_for` timeouts on all I/O & teardown (`wait_closed()`), bounded `asyncio.Semaphore` fan-out, cancellation-safe `try/finally` (never swallow `asyncio.CancelledError`), chunked DB mutations, and `< 2 MB` Temporal payloads.

4. **Mandatory Verification Gates:**
   - Run `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy core connectors solutions simulators scripts migrations`, `uv run tach check`, `uv run python scripts/ci/check_docs.py`, `semgrep`, `uv lock --check --offline`, Temporal replay gate (`simulators.replay_gate.cli`), `uv run pytest -p no:tach -W error::ResourceWarning --cov --cov-report=json:coverage.json`, and `uv run python scripts/check_coverage.py`.
