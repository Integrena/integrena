# GridTwin — Unified Virtual Utility (`apps/gridtwin/`)

Strictly non-production stateful Virtual Utility consolidating all 10 external utility system facades, deterministic chaos engine, Temporal replay non-determinism gate, and 10M-meter outage burst benchmarks inside `apps/gridtwin/`.

- Excluded from all production runtime OCI images (`Dockerfile.api`, `Dockerfile.runtime`, `Dockerfile.web`).
- Enforced non-importable from `core/`, `connectors/`, and `solutions/` via `tach.toml`.
- Refuses to start if `INTEGRENA_ENV=production`.

## Layout

- `apps/gridtwin/src/gridtwin/domain/` — Pure deterministic domain contracts, `SimulationClock`, entity schemas, DST/payload specs.
- `apps/gridtwin/src/gridtwin/world/` — Seeded utility asset registry & state builder.
- `apps/gridtwin/src/gridtwin/chaos/` — Deterministic `ChaosEngine` & orthogonal `LoadProfile × HealthProfile` operating modes.
- `apps/gridtwin/src/gridtwin/systems/` — 10 isolated utility system wire facades:
  - `hes` (`/hes/landis-gyr`, `/hes/itron`, `/hes/siemens`, `/hes/zonos`)
  - `cis` (`/cis/sap-isu`)
  - `gis` (`/gis/esri`)
  - `eam` (`/eam/maximo`)
  - `mdm` (`/mdm/oracle`, `/mdm/itron-ee`)
  - `oms` (`/oms/core`)
- `apps/gridtwin/src/gridtwin/control/` — Control Plane API (`/sim` & `/twin`), auth guard, emitter supervisor, CLI.
- `apps/gridtwin/src/gridtwin/replay_gate/` — Temporal `Replayer` CI gate (`apps/gridtwin/tests/fixtures/temporal_histories/`).
- `apps/gridtwin/src/gridtwin/benchmarks/` — Concurrent Outage Burst + AMI Backfill scale verification harness.

## CLI Usage

```bash
# Run GridTwin locally (http://127.0.0.1:9100)
pnpm --filter @integrena/gridtwin-api dev

# Inspect and control utility systems
uv run python -m gridtwin.control.cli status
uv run python -m gridtwin.control.cli set hes_landis_gyr --load CRITICAL --health HEALTHY
uv run python -m gridtwin.control.cli tick hes_landis_gyr
uv run python -m gridtwin.control.cli reconcile
uv run python -m gridtwin.control.cli reset

# Temporal Replay Non-Determinism CI Gate (all 20 golden workflow histories)
uv run python -m gridtwin.replay_gate.cli --history-dir apps/gridtwin/tests/fixtures/temporal_histories --require-all-workflows

# Outage Burst + AMI Backfill Benchmark
uv run python -m gridtwin.benchmarks.cli --preset ci
```
