"""Mechanical CI AST guardrails enforcing v8 3-root contracts, sandbox inits, and test hygiene."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[6]

_FORBIDDEN_TEST_MOCK_NAMES: frozenset[str] = frozenset({"MagicMock", "AsyncMock", "monkeypatch"})
_FORBIDDEN_TENANCY_NAMES: frozenset[str] = frozenset({"tenant_id", "scope_id"})
_FORBIDDEN_SOLUTION_NOTIFY_SYMBOLS: frozenset[str] = frozenset(
    {
        "TemporalNotificationDispatchTrigger",
        "NotificationDispatchTriggerPort",
        "build_notification_idempotency_key",
        "bind_platform_notifier",
        "bind_notify_backend",
        "create_platform_notify_backend",
        "NotifyBackendPort",
    }
)
_FORBIDDEN_SOLUTION_IMPORT_PREFIXES: tuple[str, ...] = (
    "notification.temporal",
    "notification.adapters",
    "notification.models",
    "notification.facade",
    "notification.application",
    "notification.ports",
    "temporalio.client",
)


@pytest.mark.unit
def test_solution_parent_packages_keep_empty_inits() -> None:
    energy_pkg = _REPO_ROOT / "solutions" / "energy" / "src" / "energy"
    parent_inits = (
        energy_pkg / "__init__.py",
        energy_pkg / "domain" / "__init__.py",
        energy_pkg / "domain" / "policies" / "__init__.py",
        energy_pkg / "domain" / "vee" / "__init__.py",
        energy_pkg / "mappers" / "__init__.py",
        energy_pkg / "data" / "__init__.py",
        energy_pkg / "use_cases" / "__init__.py",
        energy_pkg / "use_cases" / "outage_detection" / "__init__.py",
        energy_pkg / "use_cases" / "remote_disconnection" / "__init__.py",
        energy_pkg / "use_cases" / "bulk_ami_extract" / "__init__.py",
        energy_pkg / "use_cases" / "consumer_sync" / "__init__.py",
        energy_pkg / "use_cases" / "premise_sync" / "__init__.py",
        energy_pkg / "use_cases" / "service_point_sync" / "__init__.py",
        energy_pkg / "use_cases" / "meter_asset_sync" / "__init__.py",
        energy_pkg / "use_cases" / "grid_topology_sync" / "__init__.py",
        energy_pkg / "use_cases" / "service_order_sync" / "__init__.py",
        energy_pkg / "use_cases" / "work_order_sync" / "__init__.py",
        energy_pkg / "use_cases" / "obis_catalog" / "__init__.py",
        energy_pkg / "use_cases" / "replay" / "__init__.py",
    )
    non_empty = [
        f"{p.relative_to(_REPO_ROOT)} ({p.stat().st_size} bytes)"
        for p in parent_inits
        if not p.is_file() or p.stat().st_size != 0
    ]
    assert not non_empty, f"Solution parent __init__.py files must be 0 bytes: {non_empty}"


@pytest.mark.unit
def test_solutions_contain_zero_tenancy_columns() -> None:
    violations: list[str] = []
    solutions_src = _REPO_ROOT / "solutions"
    for py_file in sorted(solutions_src.rglob("*.py")):
        if "__pycache__" in py_file.parts or "tests" in py_file.parts:
            continue
        rel = py_file.relative_to(_REPO_ROOT)
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id in _FORBIDDEN_TENANCY_NAMES:
                    violations.append(f"{rel}:{node.lineno} field {node.target.id}")
            elif isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id in _FORBIDDEN_TENANCY_NAMES:
                        violations.append(f"{rel}:{node.lineno} assign {target.id}")
            elif isinstance(node, ast.arg) and node.arg in _FORBIDDEN_TENANCY_NAMES:
                violations.append(f"{rel}:{node.lineno} arg {node.arg}")
            elif isinstance(node, ast.Constant) and node.value in _FORBIDDEN_TENANCY_NAMES:
                violations.append(f"{rel}:{node.lineno} literal {node.value!r}")
    assert not violations, f"Vertical solutions must have zero tenancy leakage: {violations}"


@pytest.mark.unit
def test_refactored_tests_forbid_test_doubles() -> None:
    energy_uc_tests = (
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "use_cases"
    )
    guarded_test_roots = (
        _REPO_ROOT / "core" / "platform" / "config" / "tests",
        _REPO_ROOT / "core" / "platform" / "notification" / "tests" / "notification_tests",
        _REPO_ROOT / "core" / "platform" / "pubsub" / "tests" / "pubsub_tests",
        _REPO_ROOT / "core" / "platform" / "runtime" / "tests",
        _REPO_ROOT / "core" / "platform" / "sharding" / "tests",
        _REPO_ROOT / "core" / "platform" / "identity" / "tests",
        _REPO_ROOT / "core" / "control-plane" / "tests",
        _REPO_ROOT / "core" / "platform" / "correlation" / "tests",
        _REPO_ROOT / "core" / "platform" / "entity_sync" / "tests",
        _REPO_ROOT / "apps" / "sample_saas" / "tests",
        _REPO_ROOT / "apps" / "gridtwin" / "tests",
        _REPO_ROOT / "connectors" / "tests",
        _REPO_ROOT / "core" / "services" / "api" / "tests",
        _REPO_ROOT / "core" / "services" / "worker" / "tests",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "architecture",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "domain",
        _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "mappers",
        *(
            energy_uc_tests / name
            for name in (
                "http_api",
                "obis_catalog",
                "consumer_sync",
                "premise_sync",
                "service_point_sync",
                "meter_asset_sync",
                "grid_topology_sync",
                "service_order_sync",
                "work_order_sync",
            )
        ),
    )
    violations: list[str] = []
    for root_dir in guarded_test_roots:
        for py_file in sorted(root_dir.rglob("*.py")):
            if "__pycache__" in py_file.parts:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Name) and node.id in _FORBIDDEN_TEST_MOCK_NAMES:
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} uses {node.id}"
                    )
                elif isinstance(node, ast.arg) and node.arg == "monkeypatch":
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} requests monkeypatch"
                    )
                elif (
                    isinstance(node, ast.Attribute)
                    and node.attr == "patch"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "mock"
                ):
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} uses mock.patch"
                    )
    assert not violations, f"Forbidden mocks or monkeypatching detected: {violations}"


@pytest.mark.unit
def test_refactored_modules_respect_loc_ceilings() -> None:
    strict_350_roots = (
        _REPO_ROOT / "core" / "platform" / "config" / "src",
        _REPO_ROOT / "core" / "platform" / "correlation" / "src",
        _REPO_ROOT / "core" / "platform" / "entity_sync" / "src",
        _REPO_ROOT / "core" / "platform" / "entity_sync" / "tests",
        _REPO_ROOT / "core" / "platform" / "notification" / "src" / "notification" / "facade",
        _REPO_ROOT / "core" / "platform" / "notification" / "tests" / "notification_tests",
        _REPO_ROOT / "core" / "platform" / "pubsub" / "src" / "pubsub" / "connection_factory",
        _REPO_ROOT / "core" / "platform" / "pubsub" / "tests" / "pubsub_tests",
        _REPO_ROOT / "core" / "platform" / "runtime" / "src",
        _REPO_ROOT / "core" / "platform" / "http_api" / "src",
        _REPO_ROOT / "core" / "platform" / "identity" / "src",
        _REPO_ROOT / "core" / "platform" / "identity" / "tests",
        _REPO_ROOT / "core" / "platform" / "sharding" / "src" / "sharding" / "migrations",
        _REPO_ROOT / "core" / "control-plane" / "src",
        _REPO_ROOT / "core" / "control-plane" / "tests",
        _REPO_ROOT / "apps" / "sample_saas" / "src",
        _REPO_ROOT / "apps" / "sample_saas" / "tests",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "domain",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "physics",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "world",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "scenarios",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "backfill",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "control",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "systems" / "cis" / "sap_isu",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "systems" / "gis" / "esri",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "systems" / "mdm" / "oracle",
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "systems" / "oms" / "core",
        _REPO_ROOT / "apps" / "gridtwin" / "tests" / "gridtwin_tests" / "unit",
        _REPO_ROOT / "core" / "services" / "api" / "tests" / "api_tests",
        _REPO_ROOT / "core" / "services" / "worker" / "src",
        _REPO_ROOT / "core" / "services" / "worker" / "tests",
        _REPO_ROOT / "core" / "services" / "api" / "src" / "api" / "routers" / "workflows",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "data" / "tables",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "data" / "read_models",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "data" / "lakehouse",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "mappers" / "parsers",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "domain" / "vee" / "pipeline",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "domain" / "vee" / "engine_rules",
        _REPO_ROOT / "connectors" / "src" / "connectors" / "apps" / "sap_isu",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "data" / "erp",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "outage_detection",
        _REPO_ROOT
        / "solutions"
        / "energy"
        / "src"
        / "energy"
        / "use_cases"
        / "remote_disconnection",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "bulk_ami_extract",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "consumer_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "premise_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "service_point_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "meter_asset_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "grid_topology_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "service_order_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "work_order_sync",
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "obis_catalog",
        *(
            _REPO_ROOT
            / "solutions"
            / "energy"
            / "tests"
            / "energy_tests"
            / "unit"
            / "use_cases"
            / s
            for s in (
                "obis_catalog",
                "consumer_sync",
                "premise_sync",
                "service_point_sync",
                "meter_asset_sync",
                "grid_topology_sync",
                "service_order_sync",
                "work_order_sync",
            )
        ),
        _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "use_cases" / "replay",
    )
    repos_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "data" / "repositories"
    models_dir = _REPO_ROOT / "solutions" / "energy" / "src" / "energy" / "domain" / "models"
    unit_data_dir = _REPO_ROOT / "solutions" / "energy" / "tests" / "energy_tests" / "unit" / "data"
    strict_350_files = (
        _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "chaos" / "adversarial.py",
        unit_data_dir / "_db_provider_stubs.py",
        unit_data_dir / "test_db_provider_cim_orders.py",
        unit_data_dir / "test_db_provider_ops.py",
        unit_data_dir / "test_obis_catalog_provider.py",
        models_dir / "_obis_seed_static.py",
        models_dir / "obis_catalog.py",
        models_dir / "obis_catalog_ports.py",
        models_dir / "obis_seed.py",
        models_dir / "ports_master.py",
        models_dir / "ports_ops.py",
        repos_dir / "_master_upsert.py",
        repos_dir / "_meter_asset_mappers.py",
        repos_dir / "consumer_repository.py",
        repos_dir / "db_provider_assets.py",
        repos_dir / "db_provider_commands.py",
        repos_dir / "db_provider_locations.py",
        repos_dir / "db_provider_ops.py",
        repos_dir / "db_provider_orders.py",
        repos_dir / "premise_repository.py",
        repos_dir / "service_point_repository.py",
        repos_dir / "meter_hes_binding_repository.py",
        repos_dir / "grid_topology_repository.py",
        repos_dir / "meter_asset_repository.py",
        repos_dir / "_order_lock_upsert.py",
        repos_dir / "service_order_repository.py",
        repos_dir / "work_order_repository.py",
        repos_dir / "obis_catalog_repository.py",
        repos_dir / "obis_catalog_db_provider.py",
        repos_dir / "obis_catalog_provider.py",
    )
    oversized: list[str] = []
    candidate_files: list[Path] = [
        py_file
        for root_dir in strict_350_roots
        for py_file in sorted(root_dir.rglob("*.py"))
        if "__pycache__" not in py_file.parts
    ]
    candidate_files.extend(strict_350_files)
    for py_file in candidate_files:
        loc = len(py_file.read_text(encoding="utf-8").splitlines())
        if loc > 350:
            oversized.append(f"{py_file.relative_to(_REPO_ROOT)} ({loc} LOC)")
    assert not oversized, f"Modules exceeding 350 LOC ceiling: {oversized}"


@pytest.mark.unit
def test_repository_tests_forbid_conjoined_names() -> None:
    violations: list[str] = []
    for root_name in ("core", "solutions", "apps", "scripts"):
        root_dir = _REPO_ROOT / root_name
        if not root_dir.is_dir():
            continue
        for py_file in sorted(root_dir.rglob("test_*.py")):
            if "__pycache__" in py_file.parts:
                continue
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in tree.body:
                if (
                    isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                    and node.name.startswith("test_")
                    and "_and_" in node.name
                ):
                    violations.append(
                        f"{py_file.relative_to(_REPO_ROOT)}:{node.lineno} {node.name}"
                    )
    assert not violations, f"Conjoined '_and_' test function names detected: {violations}"


@pytest.mark.unit
def test_solutions_use_only_business_notify_function() -> None:
    violations: list[str] = []
    replay_gate_root = _REPO_ROOT / "apps" / "gridtwin" / "src" / "gridtwin" / "replay_gate"
    for root_name in ("solutions", "apps"):
        root_dir = _REPO_ROOT / root_name
        if not root_dir.is_dir():
            continue
        for py_file in sorted(root_dir.rglob("*.py")):
            if (
                "__pycache__" in py_file.parts
                or "tests" in py_file.parts
                or py_file.is_relative_to(replay_gate_root)
            ):
                continue
            rel = py_file.relative_to(_REPO_ROOT)
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.startswith(_FORBIDDEN_SOLUTION_IMPORT_PREFIXES):
                            violations.append(f"{rel}:{node.lineno} imports {alias.name}")
                elif isinstance(node, ast.ImportFrom) and node.module is not None:
                    if node.module.startswith(_FORBIDDEN_SOLUTION_IMPORT_PREFIXES):
                        violations.append(f"{rel}:{node.lineno} imports from {node.module}")
                    for alias in node.names:
                        if alias.name in _FORBIDDEN_SOLUTION_NOTIFY_SYMBOLS:
                            violations.append(f"{rel}:{node.lineno} imports {alias.name}")
                        elif alias.name == "*" and (
                            node.module == "notification" or node.module.startswith("notification.")
                        ):
                            violations.append(f"{rel}:{node.lineno} wildcard imports {node.module}")
                elif isinstance(node, ast.Name) and node.id in _FORBIDDEN_SOLUTION_NOTIFY_SYMBOLS:
                    violations.append(f"{rel}:{node.lineno} references {node.id}")
    assert not violations, f"Solutions must use only business notify() function: {violations}"
