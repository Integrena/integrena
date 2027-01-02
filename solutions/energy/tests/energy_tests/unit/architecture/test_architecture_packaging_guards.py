"""Architectural guard tests for runtime container split, authz neutrality, and Dockerfiles."""

from __future__ import annotations

import pytest

from ._arch_guard_helpers import (
    _REPO_ROOT,
    _discover_solution_packages,
    _extract_imported_modules,
    _extract_top_level_imports,
)


@pytest.mark.unit
def test_platform_runtime_enforces_container_isolation() -> None:
    solution_pkgs = _discover_solution_packages()
    forbidden_all = solution_pkgs | {"pubsub", "olap", "confluent_kafka", "worker", "gridtwin"}
    runtime_src = _REPO_ROOT / "core" / "platform" / "runtime" / "src" / "runtime"
    for py_file in sorted(runtime_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        bad = sorted(imported & forbidden_all)
        assert not bad, f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad}"

    forbidden_root = {"fastapi", "http_api", "uvicorn", "alembic", "sftp", "database"}
    for root_file in ("__init__.py", "loader.py", "manifest.py", "catalog.py"):
        imported = _extract_top_level_imports(runtime_src / root_file)
        bad_root = sorted(imported & forbidden_root)
        assert not bad_root, f"runtime/{root_file} must stay container-neutral (found: {bad_root})"

    api_mod_imports = _extract_imported_modules(runtime_src / "api.py")
    forbidden_api_prefixes = ("runtime.worker", "runtime.migrate", "temporal.runtime", "database")
    bad_api_mods = sorted(
        m
        for m in api_mod_imports
        if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_api_prefixes)
    )
    assert not bad_api_mods, f"runtime/api.py imports worker/migrator modules: {bad_api_mods}"

    worker_mod_imports = _extract_imported_modules(runtime_src / "worker.py")
    forbidden_worker_prefixes = ("runtime.api", "http_api", "fastapi", "uvicorn")
    bad_worker_mods = sorted(
        m
        for m in worker_mod_imports
        if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_worker_prefixes)
    )
    assert not bad_worker_mods, f"runtime/worker.py imports API-only modules: {bad_worker_mods}"


@pytest.mark.unit
def test_platform_authz_contains_zero_utility_symbols() -> None:
    legacy_tokens = (
        "UtilityCapability",
        "StandardUtilityRole",
        "UTILITY_CAPABILITY_CATALOG",
        "BUILTIN_UTILITY_ROLES",
        "expandUtilityClaimsToCapabilities",
    )
    roots = (
        _REPO_ROOT / "core" / "platform",
        _REPO_ROOT / "solutions",
        _REPO_ROOT / "core" / "services" / "api" / "src",
        _REPO_ROOT / "core" / "services" / "worker" / "src",
        _REPO_ROOT / "core" / "services" / "web" / "src",
    )
    violations: list[str] = []
    for root in roots:
        if not root.exists():
            continue
        for src_file in sorted(root.rglob("*")):
            if (
                not src_file.is_file()
                or src_file.suffix not in {".py", ".ts", ".tsx"}
                or "tests" in src_file.parts
                or "__pycache__" in src_file.parts
            ):
                continue
            text = src_file.read_text(encoding="utf-8")
            for token in legacy_tokens:
                if token in text:
                    violations.append(f"{src_file.relative_to(_REPO_ROOT)} contains '{token}'")
    assert not violations, "Legacy utility authz symbols remain:\n" + "\n".join(violations)

    forbidden_authz_vocab = ("nerc cip", "outage", "feeder", "meter", "utility")
    authz_src = _REPO_ROOT / "core" / "platform" / "authz" / "src"
    vocab_violations: list[str] = []
    for py_file in sorted(authz_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        lowered = py_file.read_text(encoding="utf-8").lower()
        for word in forbidden_authz_vocab:
            if word in lowered:
                vocab_violations.append(f"{py_file.relative_to(_REPO_ROOT)} contains '{word}'")
    assert not vocab_violations, (
        "Vertical vocabulary leaked into core/platform/authz/src:\n" + "\n".join(vocab_violations)
    )


@pytest.mark.unit
def test_api_plugin_has_zero_worker_or_workflow_imports() -> None:
    forbidden_top = frozenset(
        {
            "worker",
            "pubsub",
            "sftp",
            "olap",
            "polars",
            "duckdb",
            "pyiceberg",
            "confluent_kafka",
            "alembic",
            "gridtwin",
        }
    )
    forbidden_prefixes = (
        "runtime.worker",
        "runtime.migrate",
        "energy.mappers",
        "energy.domain.vee.sinks",
        "energy.domain.vee.pipeline",
        "connectors.runtime",
    )
    energy_src = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    use_cases_root = energy_src / "use_cases"
    endpoint_files = [
        p
        for root in (energy_src / "data", use_cases_root)
        if root.is_dir()
        for p in sorted(root.rglob("*endpoints.py"))
        if "__pycache__" not in p.parts
    ]
    assert endpoint_files, (
        "Expected declarative endpoint modules under energy/data/ or energy/use_cases/"
    )
    for py_file in endpoint_files:
        bad_top = sorted(_extract_top_level_imports(py_file) & forbidden_top)
        assert not bad_top, (
            f"{py_file.relative_to(_REPO_ROOT)} imports forbidden modules: {bad_top}"
        )
        full_imports = _extract_imported_modules(py_file)
        bad_sub = sorted(
            m
            for m in full_imports
            if any(m == pref or m.startswith(f"{pref}.") for pref in forbidden_prefixes)
            or m == "energy.composition"
            or m.endswith((".wiring", ".activities", ".workflow"))
        )
        assert not bad_sub, (
            f"{py_file.relative_to(_REPO_ROOT)} imports worker-only modules: {bad_sub}"
        )

    for py_file in sorted(energy_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        assert "fastapi" not in _extract_top_level_imports(py_file), (
            f"HTTP framework leakage: '{py_file.relative_to(_REPO_ROOT)}' imports fastapi; "
            "declare pure-Python ApiEndpointSpec handlers mounted by core/services/api/."
        )
    for uc_file in sorted(use_cases_root.rglob("*.py")):
        if "__pycache__" in uc_file.parts:
            continue
        assert uc_file.name != "wiring.py", (
            f"Per-use-case DI file '{uc_file.relative_to(_REPO_ROOT)}' is forbidden; "
            "wire all Energy use cases in solutions/energy/src/energy/composition.py."
        )


@pytest.mark.unit
def test_dockerfiles_enforce_runtime_container_isolation() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    for expected in (
        "--package api --package energy --package connectors --extra api",
        "'runtime'",
        "'energy'",
        "'polars'",
        "'duckdb'",
        "'pyiceberg'",
        "'runtime.worker'",
        "/app/core/ui",
        "'pubsub'",
        "/app/core/platform/sftp",
        "/app/core/platform/olap",
        "/app/core/services/worker",
        "/app/core/services/web",
        "/app/core/control-plane",
        "/app/apps",
        "'sharding'",
        "'control_plane'",
        "'sample_saas'",
        "integrena.modules",
        "INTEGRENA_ENABLED_MODULES",
        "import api.main",
    ):
        assert expected in api_df, f"Dockerfile.api missing isolation guard token: {expected}"

    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    for expected in (
        "--package runtime",
        "--package connectors",
        "--package energy",
        "--package worker",
        "--extra worker",
        "--extra migrations",
        "'fastapi'",
        "'uvicorn'",
        "'http_api'",
        "'api'",
        "'duckdb'",
        "'energy.data.api_state'",
        "/app/core/services/api",
        "/app/core/platform/http_api",
        "/app/core/ui",
        "/app/core/services/web",
        "/app/core/control-plane",
        "/app/apps",
        "'sharding'",
        "'control_plane'",
        "'sample_saas'",
        "integrena.modules",
    ):
        assert expected in runtime_df, f"Dockerfile.runtime missing token: {expected}"
    assert "--package api" not in runtime_df
    assert "--package http-api" not in runtime_df


@pytest.mark.unit
def test_dockerfiles_enforce_supply_chain_standards() -> None:
    api_df = (_REPO_ROOT / "docker" / "Dockerfile.api").read_text(encoding="utf-8")
    runtime_df = (_REPO_ROOT / "docker" / "Dockerfile.runtime").read_text(encoding="utf-8")
    web_df = (_REPO_ROOT / "docker" / "Dockerfile.web").read_text(encoding="utf-8")
    for name, df in (
        ("Dockerfile.api", api_df),
        ("Dockerfile.runtime", runtime_df),
        ("Dockerfile.web", web_df),
    ):
        from_lines = [line.strip() for line in df.splitlines() if line.strip().startswith("FROM ")]
        assert from_lines, f"{name} must declare FROM stages"
        for line in from_lines:
            assert "@sha256:" in line, f"{name} has unpinned FROM base image: {line}"
        assert "--mount=type=cache" in df, f"{name} must use BuildKit cache mounts"
        assert "org.opencontainers.image.source" in df, f"{name} missing OCI labels"
        assert "STOPSIGNAL " in df, f"{name} missing explicit STOPSIGNAL"

    for name, df in (("Dockerfile.api", api_df), ("Dockerfile.runtime", runtime_df)):
        assert "--no-editable" in df, f"{name} must install workspace wheels non-editably"
        assert "--no-cache" not in df, f"{name} must use BuildKit cache mount instead of --no-cache"
        assert "USER 10001:10001" in df, f"{name} must run as non-root USER 10001:10001"
        assert "COPY --from=builder --chown=root:10001 /app/core" not in df, (
            f"{name} must not copy raw /app/core source tree into runtime"
        )

    assert "USER 101" in web_df, "Dockerfile.web must run as non-root USER 101"
    assert "ARG VITE_" not in web_df, "Dockerfile.web must not bake VITE_* config at build time"
    assert "VITE_UTILITY_ID" not in web_df, "Dockerfile.web must not leak vertical utility IDs"


@pytest.mark.unit
def test_gridtwin_dockerfile_supply_chain_standards() -> None:
    gridtwin_df_path = _REPO_ROOT / "apps" / "gridtwin" / "Dockerfile"
    assert gridtwin_df_path.is_file(), "apps/gridtwin/Dockerfile must exist for local K8s testing"
    gridtwin_df = gridtwin_df_path.read_text(encoding="utf-8")

    from_lines = [
        line.strip() for line in gridtwin_df.splitlines() if line.strip().startswith("FROM ")
    ]
    assert len(from_lines) == 2, "apps/gridtwin/Dockerfile must be a 2-stage build"
    for line in from_lines:
        assert "@sha256:" in line, f"apps/gridtwin/Dockerfile has unpinned FROM: {line}"

    for expected in (
        "--mount=type=cache",
        "--package gridtwin",
        "--no-editable",
        "USER 10001:10001",
        "STOPSIGNAL SIGTERM",
        "org.opencontainers.image.source",
    ):
        assert expected in gridtwin_df, f"apps/gridtwin/Dockerfile missing guard token: {expected}"
    assert "--no-cache" not in gridtwin_df, "Use BuildKit cache mount instead of --no-cache"


@pytest.mark.unit
def test_gridtwin_dockerfile_non_prod_isolation() -> None:
    gridtwin_df = (_REPO_ROOT / "apps" / "gridtwin" / "Dockerfile").read_text(encoding="utf-8")
    for expected in (
        'GridTwinSettings(env="production")',
        '"api"',
        '"http_api"',
        '"worker"',
        '"sample_saas"',
    ):
        assert expected in gridtwin_df, (
            f"apps/gridtwin/Dockerfile missing isolation guard: {expected}"
        )

    assert "--package api" not in gridtwin_df, "GridTwin image must not pull core/services/api"
    release_wf = (_REPO_ROOT / ".github" / "workflows" / "release-images.yml").read_text(
        encoding="utf-8"
    )
    assert "apps/gridtwin/Dockerfile" not in release_wf, (
        "Non-production apps/gridtwin/Dockerfile must NEVER be published by release-images.yml"
    )


@pytest.mark.unit
def test_platform_database_sharding_sandbox_boundaries() -> None:
    database_src = _REPO_ROOT / "core" / "platform" / "database" / "src" / "database"
    for py_file in sorted(database_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        imported = _extract_top_level_imports(py_file)
        assert "sharding" not in imported, (
            f"{py_file.relative_to(_REPO_ROOT)} must stay tenancy-agnostic (imports sharding)"
        )

    sandbox_file = (
        _REPO_ROOT / "core" / "platform" / "sharding" / "src" / "sharding" / "temporal_sandbox.py"
    )
    forbidden_sandbox_top = frozenset({"sqlalchemy", "asyncpg", "obstore", "httpx", "fastapi"})
    bad_top = sorted(_extract_top_level_imports(sandbox_file) & forbidden_sandbox_top)
    assert not bad_top, f"temporal_sandbox.py imports non-deterministic modules: {bad_top}"
    for imp in _extract_imported_modules(sandbox_file):
        assert not imp.startswith("sharding.adapters"), (
            f"temporal_sandbox.py must stay 100% pure (found '{imp}')"
        )
