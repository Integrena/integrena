"""Permanent V0 3-Root Option A AST guards for solutions/ and top-level connectors/."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from ._arch_guard_helpers import (
    _REPO_ROOT,
    _discover_solution_packages,
    _extract_imported_modules,
    _extract_top_level_imports,
)

_FORBIDDEN_SOLUTION_FILENAMES: frozenset[str] = frozenset(
    {"worker.py", "correlation.py", "manifest_loader.py", "slice.py"}
)
_FORBIDDEN_SOLUTION_DIRNAMES: frozenset[str] = frozenset(
    {
        "adapters",
        "api",
        "cockpit",
        "data_explorer",
        "erp",
        "extensions",
        "gateways",
        "routes",
        "support_diagnostics",
        "_shared",
    }
)
_FORBIDDEN_SOLUTION_TOP_LEVEL_DIRS: frozenset[str] = frozenset(
    {
        "adapters",
        "api",
        "contracts",
        "entities",
        "erp",
        "logic",
        "normalizers",
        "routes",
        "workflows",
    }
)
_FORBIDDEN_SOLUTION_PLUMBING_SYMBOLS: frozenset[str] = frozenset(
    {
        "WorkerModuleBundle",
        "WorkerModuleSpec",
        "discover_egress_slugs_fn",
        "worker_module_factory",
        "api_module_factory",
    }
)
_FORBIDDEN_SOLUTION_TRANSPORT_TOPS: frozenset[str] = frozenset(
    {"confluent_kafka", "fastapi", "httpx"}
)
_ALLOWED_ENERGY_TOP_LEVEL: frozenset[str] = frozenset(
    {
        "__init__.py",
        "py.typed",
        "manifest.py",
        "composition.py",
        "domain",
        "mappers",
        "data",
        "use_cases",
    }
)
_FORBIDDEN_CONNECTOR_MANIFEST_TOPS: frozenset[str] = frozenset(
    {"httpx", "lxml", "polars", "confluent_kafka"}
)
_FORBIDDEN_LAYER1_VERTICAL_SYMBOLS: frozenset[str] = frozenset(
    {
        "hes_registry",
        "mdm_registry",
        "erp_endpoints",
        "HesConnectorRegistry",
        "MdmEgressRegistry",
        "PlatformTemporalOpsAdapter",
        "TemporalOpsAdapterPort",
        "LiveExtractionProgressDto",
    }
)
_FORBIDDEN_RUNTIME_PREV0_SYMBOLS: frozenset[str] = frozenset(
    {
        "workflow_modules",
        "static_egress_slugs",
        "egress_rate_limits",
        "worker_module_factory",
        "api_module_factory",
        "api_extensions_factory",
        "discover_egress_slugs_fn",
        "slice_replay_kind",
        "quarantine_reprocess_kind",
    }
)
_ALLOWED_ENERGY_UNIT_TEST_DIRS: frozenset[str] = frozenset(
    {"architecture", "domain", "mappers", "data", "use_cases"}
)
_ALLOWED_ENERGY_INTEGRATION_TEST_DIRS: frozenset[str] = frozenset({"data", "use_cases"})


@pytest.mark.unit
def test_solutions_forbid_platform_plumbing_paths() -> None:
    solutions_root = _REPO_ROOT / "solutions"
    violations: list[str] = []
    for sol_dir in sorted(solutions_root.iterdir()):
        src_root = sol_dir / "src"
        if not src_root.is_dir():
            continue
        for pkg_dir in sorted(src_root.iterdir()):
            if not pkg_dir.is_dir() or pkg_dir.name == "__pycache__":
                continue
            for child in sorted(pkg_dir.iterdir()):
                if child.is_dir() and child.name in _FORBIDDEN_SOLUTION_TOP_LEVEL_DIRS:
                    violations.append(f"forbidden top-level dir: {child.relative_to(_REPO_ROOT)}")
            for path in sorted(pkg_dir.rglob("*")):
                if "__pycache__" in path.parts:
                    continue
                if path.is_file() and path.name in _FORBIDDEN_SOLUTION_FILENAMES:
                    violations.append(f"forbidden file: {path.relative_to(_REPO_ROOT)}")
                if path.is_dir() and path.name in _FORBIDDEN_SOLUTION_DIRNAMES:
                    violations.append(f"forbidden dir: {path.relative_to(_REPO_ROOT)}")
    assert not violations, "Platform plumbing leaked into solutions/:\n" + "\n".join(violations)


@pytest.mark.unit
def test_solutions_forbid_platform_plumbing_transport_imports() -> None:
    solutions_root = _REPO_ROOT / "solutions"
    violations: list[str] = []
    for py_file in sorted(solutions_root.rglob("*.py")):
        if "__pycache__" in py_file.parts or "tests" in py_file.parts or "src" not in py_file.parts:
            continue
        rel = py_file.relative_to(_REPO_ROOT)
        top_imports = _extract_top_level_imports(py_file)
        bad_transport = sorted(top_imports & _FORBIDDEN_SOLUTION_TRANSPORT_TOPS)
        if bad_transport:
            violations.append(f"{rel}: imports forbidden transport {bad_transport}")

        in_data_layer = "data" in py_file.parts
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                for alias in node.names:
                    if alias.name in _FORBIDDEN_SOLUTION_PLUMBING_SYMBOLS:
                        violations.append(f"{rel}:{node.lineno} imports {alias.name}")
                    if not in_data_layer and alias.name == "SQLAlchemyError":
                        violations.append(
                            f"{rel}:{node.lineno} imports SQLAlchemyError outside data/"
                        )
            elif isinstance(node, ast.Name):
                if node.id in _FORBIDDEN_SOLUTION_PLUMBING_SYMBOLS:
                    violations.append(f"{rel}:{node.lineno} references {node.id}")
                if not in_data_layer and node.id == "SQLAlchemyError":
                    violations.append(
                        f"{rel}:{node.lineno} references SQLAlchemyError outside data/"
                    )
    assert not violations, "Forbidden solution imports/symbols detected:\n" + "\n".join(violations)


@pytest.mark.unit
def test_energy_top_level_layout_matches_four_folder_whitelist() -> None:
    energy_pkg = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    actual = {p.name for p in energy_pkg.iterdir() if p.name != "__pycache__"}
    assert actual == _ALLOWED_ENERGY_TOP_LEVEL, (
        f"solutions/energy/src/energy/ must contain ONLY {_ALLOWED_ENERGY_TOP_LEVEL}, "
        f"found: {sorted(actual)}"
    )


@pytest.mark.unit
def test_energy_use_case_dirs_keep_empty_inits() -> None:
    use_cases_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases"
    slices = [p for p in sorted(use_cases_dir.iterdir()) if p.is_dir() and p.name != "__pycache__"]
    assert slices, "Expected vertical slice directories under energy/use_cases/"
    non_empty: list[str] = []
    for slice_dir in slices:
        init_file = slice_dir / "__init__.py"
        if not init_file.is_file() or init_file.stat().st_size != 0:
            size = init_file.stat().st_size if init_file.is_file() else -1
            non_empty.append(f"{init_file.relative_to(_REPO_ROOT)} ({size} bytes)")
    assert not non_empty, f"Use-case slice __init__.py files must be 0 bytes: {non_empty}"


@pytest.mark.unit
def test_connectors_package_enforces_domain_manifest_purity() -> None:
    connectors_src = _REPO_ROOT / "connectors" / "src" / "connectors"
    solution_pkgs = _discover_solution_packages()
    forbidden_domain = solution_pkgs | {"solutions", "api", "worker", "gridtwin"}
    violations: list[str] = []
    for py_file in sorted(connectors_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        rel = py_file.relative_to(_REPO_ROOT)
        bad_domain = sorted(_extract_top_level_imports(py_file) & forbidden_domain)
        if bad_domain:
            violations.append(f"{rel}: imports forbidden package(s) {bad_domain}")

    manifest_files: list[Path] = [
        connectors_src / "__init__.py",
        connectors_src / "registry.py",
        *sorted((connectors_src / "apps").glob("*/manifest.py")),
        *sorted((connectors_src / "protocols").glob("*/manifest.py")),
    ]
    assert len(manifest_files) >= 18
    for py_file in manifest_files:
        rel = py_file.relative_to(_REPO_ROOT)
        bad_top = sorted(_extract_top_level_imports(py_file) & _FORBIDDEN_CONNECTOR_MANIFEST_TOPS)
        if bad_top:
            violations.append(f"{rel}: manifest imports heavy SDK(s) {bad_top}")
        bad_runtime = sorted(
            m
            for m in _extract_imported_modules(py_file)
            if m == "connectors.runtime" or m.startswith("connectors.runtime.")
        )
        if bad_runtime:
            violations.append(f"{rel}: manifest imports connectors.runtime ({bad_runtime})")
    assert not violations, "Connector purity violations:\n" + "\n".join(violations)


@pytest.mark.unit
def test_energy_manifest_declares_zero_inline_vendor_entity_maps() -> None:
    manifest_file = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "manifest.py"
    tree = ast.parse(manifest_file.read_text(encoding="utf-8"), filename=str(manifest_file))
    inline_tuple_dicts: list[int] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for key in node.keys:
                if isinstance(key, ast.Tuple) and len(key.elts) == 2:
                    inline_tuple_dicts.append(node.lineno)
                    break
    assert not inline_tuple_dicts, (
        "solutions/energy/src/energy/manifest.py must not declare inline vendor entity maps "
        f"(move to energy/mappers/registry.py); found at lines {inline_tuple_dicts}"
    )


@pytest.mark.unit
def test_core_layer1_forbids_vertical_registry_symbols() -> None:
    violations: list[str] = []
    for base in (_REPO_ROOT / "core" / "platform", _REPO_ROOT / "core" / "services"):
        for py_file in sorted(base.rglob("*.py")):
            if "__pycache__" in py_file.parts or "src" not in py_file.parts:
                continue
            rel = py_file.relative_to(_REPO_ROOT)
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom):
                    for alias in node.names:
                        if alias.name in _FORBIDDEN_LAYER1_VERTICAL_SYMBOLS:
                            violations.append(f"{rel}:{node.lineno} imports {alias.name}")
                elif isinstance(node, ast.Name) and node.id in _FORBIDDEN_LAYER1_VERTICAL_SYMBOLS:
                    violations.append(f"{rel}:{node.lineno} references {node.id}")
                elif (
                    isinstance(node, ast.Attribute)
                    and node.attr in _FORBIDDEN_LAYER1_VERTICAL_SYMBOLS
                ):
                    violations.append(f"{rel}:{node.lineno} accesses .{node.attr}")
    assert not violations, "Layer-1 core must not reference vertical registries:\n" + "\n".join(
        violations
    )


@pytest.mark.unit
def test_core_runtime_forbids_dead_prev0_fields() -> None:
    runtime_src = _REPO_ROOT / "core" / "platform" / "runtime" / "src"
    violations: list[str] = []
    for py_file in sorted(runtime_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        rel = py_file.relative_to(_REPO_ROOT)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id in _FORBIDDEN_RUNTIME_PREV0_SYMBOLS:
                    violations.append(f"{rel}:{node.lineno} field {node.target.id}")
            elif isinstance(node, ast.arg) and node.arg in _FORBIDDEN_RUNTIME_PREV0_SYMBOLS:
                violations.append(f"{rel}:{node.lineno} arg {node.arg}")
            elif isinstance(node, ast.Name) and node.id in _FORBIDDEN_RUNTIME_PREV0_SYMBOLS:
                violations.append(f"{rel}:{node.lineno} references {node.id}")
    assert not violations, "Dead pre-V0 symbols leaked into runtime:\n" + "\n".join(violations)


@pytest.mark.unit
def test_energy_tests_enforce_option_a_taxonomy_whitelist() -> None:
    tests_root = _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests"
    actual_unit = {
        p.name for p in (tests_root / "unit").iterdir() if p.is_dir() and p.name != "__pycache__"
    }
    actual_integration = {
        p.name
        for p in (tests_root / "integration").iterdir()
        if p.is_dir() and p.name != "__pycache__"
    }
    assert actual_unit == _ALLOWED_ENERGY_UNIT_TEST_DIRS, (
        f"energy_tests/unit/ must match {_ALLOWED_ENERGY_UNIT_TEST_DIRS}, "
        f"found: {sorted(actual_unit)}"
    )
    assert actual_integration == _ALLOWED_ENERGY_INTEGRATION_TEST_DIRS, (
        f"energy_tests/integration/ must match {_ALLOWED_ENERGY_INTEGRATION_TEST_DIRS}, "
        f"found: {sorted(actual_integration)}"
    )
    cockpit_test_dirs = [
        str(p.relative_to(_REPO_ROOT))
        for p in sorted(tests_root.rglob("*"))
        if p.is_dir() and p.name == "cockpit"
    ]
    assert not cockpit_test_dirs, f"UI-named cockpit dir forbidden in tests: {cockpit_test_dirs}"


@pytest.mark.unit
def test_solutions_forbid_sqlalchemy_outside_data_layer() -> None:
    solutions_root = _REPO_ROOT / "solutions"
    violations: list[str] = []
    for py_file in sorted(solutions_root.rglob("*.py")):
        if "__pycache__" in py_file.parts or "tests" in py_file.parts or "src" not in py_file.parts:
            continue
        if "data" in py_file.parts:
            continue
        if "sqlalchemy" in _extract_top_level_imports(py_file):
            violations.append(str(py_file.relative_to(_REPO_ROOT)))
    assert not violations, (
        "SQLAlchemy imports in solutions/ are strictly confined to data/:\n" + "\n".join(violations)
    )


@pytest.mark.unit
def test_solutions_forbid_global_domain_enums_god_file() -> None:
    solutions_root = _REPO_ROOT / "solutions"
    violations = [
        str(p.relative_to(_REPO_ROOT))
        for p in sorted(solutions_root.rglob("enums.py"))
        if "__pycache__" not in p.parts and "domain" in p.parts and "models" in p.parts
    ]
    assert not violations, (
        "Global domain/models/enums.py GOD files are forbidden in solutions/; "
        "co-locate enums with their owning entity or use-case:\n" + "\n".join(violations)
    )


@pytest.mark.unit
def test_profile_read_enforces_two_file_four_subdir_layout() -> None:
    pr_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "profile_read"
    actual_subdirs = {p.name for p in pr_dir.iterdir() if p.is_dir() and p.name != "__pycache__"}
    expected_subdirs = {"instantaneous", "daily_load", "delta_load", "billing"}
    assert actual_subdirs == expected_subdirs, (
        f"profile_read/ must contain ONLY {sorted(expected_subdirs)} (zero common/ folder); "
        f"found: {sorted(actual_subdirs)}"
    )
    actual_files = {p.name for p in pr_dir.iterdir() if p.is_file()}
    expected_files = {"__init__.py", "workflow.py", "activities.py"}
    assert actual_files == expected_files, (
        f"profile_read/ must follow the 2-file use-case standard {sorted(expected_files)} "
        f"(zero slice.py/contracts.py/endpoints.py/commands.py/intake.py); "
        f"found: {sorted(actual_files)}"
    )


@pytest.mark.unit
def test_platform_command_dispatch_is_temporal_free_industry_agnostic() -> None:
    cd_src = _REPO_ROOT / "core" / "platform" / "command_dispatch" / "src" / "command_dispatch"
    solution_pkgs = _discover_solution_packages()
    forbidden = solution_pkgs | {"temporalio", "temporal", "connectors", "api", "worker", "fastapi"}
    violations: list[str] = []
    for py_file in sorted(cd_src.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad = sorted(_extract_top_level_imports(py_file) & forbidden)
        if bad:
            violations.append(f"{py_file.relative_to(_REPO_ROOT)}: imports forbidden {bad}")
    assert not violations, (
        "core/platform/command_dispatch must stay 100% Temporal-free & industry-agnostic:\n"
        + "\n".join(violations)
    )


@pytest.mark.unit
def test_solutions_forbid_read_models_ops_read_directories() -> None:
    solutions_root = _REPO_ROOT / "solutions"
    forbidden_dirs = {"read_models", "ops_read"}
    violations = [
        str(p.relative_to(_REPO_ROOT))
        for p in sorted(solutions_root.rglob("*"))
        if p.is_dir()
        and p.name in forbidden_dirs
        and "__pycache__" not in p.parts
        and "tests" not in p.parts
    ]
    assert not violations, (
        "Observability & read-model engines live in Root 1 (core/platform/http_api/observability/), "
        "not inside solutions/:\n" + "\n".join(violations)
    )


@pytest.mark.unit
def test_platform_http_api_observability_stays_fastapi_solution_free() -> None:
    obs_root = _REPO_ROOT / "core" / "platform" / "http_api" / "src" / "http_api" / "observability"
    assert obs_root.is_dir(), "Expected Root-1 observability package at http_api/observability/"
    forbidden = _discover_solution_packages() | {"fastapi", "starlette", "uvicorn", "connectors"}
    violations: list[str] = []
    for py_file in sorted(obs_root.rglob("*.py")):
        if "__pycache__" in py_file.parts:
            continue
        bad = sorted(_extract_top_level_imports(py_file) & forbidden)
        if bad:
            violations.append(f"{py_file.relative_to(_REPO_ROOT)} imports forbidden {bad}")
    assert not violations, (
        "core/platform/http_api/observability must stay FastAPI-free & industry-agnostic:\n"
        + "\n".join(violations)
    )


@pytest.mark.unit
def test_platform_forbids_retired_vertical_read_model_ports() -> None:
    retired_ports = frozenset(
        {
            "HealthOverviewProviderPort",
            "LineageSearchProviderPort",
            "PipelineMetricsProviderPort",
            "WorkflowPipelineEnricherPort",
            "RecordLineageResolverPort",
            "CompositePipelineMetricsProvider",
            "CompositeWorkflowPipelineEnricher",
        }
    )
    platform_src = _REPO_ROOT / "core" / "platform"
    violations: list[str] = []
    for py_file in sorted(platform_src.rglob("*.py")):
        if "__pycache__" in py_file.parts or "tests" in py_file.parts or "src" not in py_file.parts:
            continue
        text = py_file.read_text(encoding="utf-8")
        for sym in retired_ports:
            if sym in text:
                violations.append(f"{py_file.relative_to(_REPO_ROOT)} references retired '{sym}'")
    assert not violations, (
        "Retired vertical read-model Ports must not exist in core/platform:\n"
        + "\n".join(violations)
    )
