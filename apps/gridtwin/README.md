# GridTwin — Unified Virtual Utility (`apps/gridtwin/`)

Strictly non-production stateful Virtual Utility consolidating all 10 external utility system facades, deterministic physics & closed-loop causality, 12 flagship scenarios, zero-dual-schema historical backfill, Temporal replay non-determinism gate, 10M-meter outage burst benchmarks, and the GridTwin Studio UI (`:5175`).

- Excluded from all production runtime OCI images (`Dockerfile.api`, `Dockerfile.runtime`, `Dockerfile.web`).
- Enforced non-importable from `core/`, `connectors/`, and `solutions/` via `tach.toml`.
- Refuses to start if `INTEGRENA_ENV=production`.

## Layout

- `apps/gridtwin/src/gridtwin/domain/` — Pure deterministic domain contracts (`SimulationClock`, topology, assets, telemetry, malformed records, scenario & backfill contracts).
- `apps/gridtwin/src/gridtwin/physics/` — Pure deterministic math (weather, diurnal/DST load profiles, CT/PT & Kirchhoff power flow, IEEE 1366 reliability).
- `apps/gridtwin/src/gridtwin/world/` — Multi-utility `WorldRuntime`, SCD Type-2 topology store, closed-loop causality engine, atomic checkpointing.
- `apps/gridtwin/src/gridtwin/chaos/` — Deterministic `ChaosEngine`, `LoadProfile × HealthProfile` modes, and strictly opt-in adversarial red-team corpus.
- `apps/gridtwin/src/gridtwin/scenarios/` — Open-Closed registry for all 12 flagship scenarios & bounded `VerificationLedger`.
- `apps/gridtwin/src/gridtwin/backfill/` — Bounded-memory streaming historical AMI backfill (authentic Bronze drops or in-process `solutions/energy` Pre-VEE bridge — zero dual Silver schema).
- `apps/gridtwin/src/gridtwin/systems/` — 10 isolated utility system wire facades:
  - `hes` (`/hes/landis-gyr`, `/hes/itron`, `/hes/siemens`, `/hes/zonos`)
  - `cis` (`/cis/sap-isu`)
  - `gis` (`/gis/esri`)
  - `eam` (`/eam/maximo`)
  - `mdm` (`/mdm/oracle`, `/mdm/itron-ee`)
  - `oms` (`/oms/core`)
- `apps/gridtwin/src/gridtwin/control/` — Control Plane API (`/twin/*`: `/overview`, `/topology`, `/namespaces`, `/components`, `/clock`, `/scenarios`, `/verification`, `/backfill`, `/reconcile`, `/reset`), auth guard, emitter supervisor, CLI.
- `apps/gridtwin/src/gridtwin/replay_gate/` — Temporal `Replayer` CI gate (`apps/gridtwin/tests/fixtures/temporal_histories/`).
- `apps/gridtwin/src/gridtwin/benchmarks/` — Concurrent Outage Burst + AMI Backfill scale verification harness.
- `apps/gridtwin/tests/gridtwin_tests/` — 1:1 mirror of `src/gridtwin/` (`unit/{domain,physics,world,chaos,scenarios,systems,control}/`, `integration/`, `e2e/`).
- `apps/gridtwin/web/` — GridTwin Studio UI (`@integrena/gridtwin-web`, React 19 + `@integrena/ui`, port `5175`) with 5 functional views: **Grid Overview**, **Utility Systems**, **Scenarios**, **Historical Backfill**, and **Verification**.

## Local Usage (Shopify-Style Standalone App)

GridTwin is a self-contained app under `apps/gridtwin/`. It reads **only `GRIDTWIN_*` environment variables** (see [`.env.example`](.env.example)) and never borrows Integrena Core's `.env` or `INTEGRENA_*` infrastructure settings. By default it boots in pure in-memory mode with zero external dependencies.

```bash
# Run GridTwin standalone (API http://127.0.0.1:9100 + Studio UI http://localhost:5175)
pnpm run gridtwin

# Or run API / UI individually
pnpm run gridtwin:api
pnpm run gridtwin:ui

# Optional: connect GridTwin to a running cell's Kafka & Object Store (Docker Compose or K8s)
GRIDTWIN_KAFKA_BOOTSTRAP_SERVERS=localhost:19092 \
GRIDTWIN_OBJECT_STORE_ENDPOINT=http://localhost:9000 \
  pnpm run gridtwin

# Inspect and control utility systems via CLI
uv run python -m gridtwin.control.cli status
uv run python -m gridtwin.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY
uv run python -m gridtwin.control.cli tick hes_landis_gyr
uv run python -m gridtwin.control.cli reconcile
uv run python -m gridtwin.control.cli reset

# Temporal Replay Non-Determinism CI Gate (all 20 golden workflow histories)
uv run python -m gridtwin.replay_gate.cli --history-dir apps/gridtwin/tests/fixtures/temporal_histories --require-all-workflows

# Outage Burst + AMI Backfill Benchmark
uv run python -m gridtwin.benchmarks.cli --preset ci

# Build strictly non-production GridTwin container (for local kind cluster)
docker build -f apps/gridtwin/Dockerfile -t integrena/gridtwin:local .
```
