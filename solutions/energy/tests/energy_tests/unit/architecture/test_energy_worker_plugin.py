"""SRP unit tests for declarative Energy worker manifest resolution and connector manifest loading."""

from __future__ import annotations

import ast
import json
from pathlib import Path
from typing import cast

import pytest

from connectors.runtime.manifest_loader import (
    extract_egress_rate_limits,
    load_connector_manifest,
    validate_connector_manifest_file,
    validate_connector_manifest_from_settings,
)
from delivery_ledger import DeliveryExecutorPort
from energy.domain.catalog import REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME
from energy.manifest import ENERGY_WORKFLOW_CLASSES, build_module
from http_client import HttpClientPort, SoapClientPort
from runtime import CallableRef, load_module_manifests
from runtime.worker import (
    WorkerModuleSpec,
    resolve_worker_modules,
    validate_stream_triggers_against_catalog,
)
from seedwork import resolve_callable_ref
from storage import ClaimCheckPort
from temporal import WorkflowCatalog


@pytest.mark.unit
def test_energy_worker_module_loads_declaratively_via_entry_point() -> None:
    manifest = build_module()
    loaded_manifests = load_module_manifests(("energy",))
    loaded_workers = resolve_worker_modules(loaded_manifests)
    assert len(loaded_workers) == 1
    worker_mod = loaded_workers[0]
    assert isinstance(worker_mod, WorkerModuleSpec)
    assert worker_mod.name == "energy"
    # 1 explicit ENERGY_WORKFLOW_CLASSES + 21 auto-discovered via manifest.workflow_packages
    assert manifest.workflow_packages == (
        "energy.use_cases.profile_read",
        "energy.use_cases.remote_disconnection",
        "energy.use_cases.outage_detection",
        "energy.use_cases.bulk_ami_extract",
    )
    expected_workflow_count = len(ENERGY_WORKFLOW_CLASSES) + 21
    assert len(worker_mod.workflow_classes) == expected_workflow_count
    assert len(manifest.passthrough_modules) >= 1
    catalog = WorkflowCatalog.from_workflows(worker_mod.workflow_classes)
    triggers = validate_stream_triggers_against_catalog((manifest,), catalog)
    assert REMOTE_DISCONNECT_COMMANDS_TRIGGER_NAME in triggers
    expected_validator = CallableRef(
        module_path="connectors.runtime.manifest_loader",
        attribute_name="validate_connector_manifest_from_settings",
    )
    assert expected_validator in manifest.startup_validators
    assert (
        resolve_callable_ref(expected_validator).unwrap()
        is validate_connector_manifest_from_settings
    )


@pytest.mark.unit
def test_validate_connector_manifest_parses_valid_manifest(tmp_path: Path) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "hes": {
                    "landis_gyr": {"base_url": "https://lg.example.com/api", "max_rps": 15},
                    "itron": {"endpoint_url": "https://itron.example.com/soap"},
                },
                "mdm": {"oracle_mdm": {"endpoint_url": "https://mdm.example.com/api"}},
                "erp": {"sap_isu": {"base_url": "https://erp.example.com/api", "max_rps": 5.5}},
            }
        ),
        encoding="utf-8",
    )
    parsed = validate_connector_manifest_file(manifest_file)
    limits = extract_egress_rate_limits(parsed)
    assert limits == {"landis_gyr": 15.0, "sap_isu": 5.5}

    loaded = load_connector_manifest(
        manifest_file,
        http_client=cast(HttpClientPort, object()),
        soap_client=cast(SoapClientPort, object()),
        claim_check_router=cast(ClaimCheckPort, object()),
        delivery_executor=cast(DeliveryExecutorPort, object()),
    )
    assert set(loaded.hes_registry.registered_vendors) == {"itron", "landis_gyr"}
    assert loaded.mdm_registry.registered_systems == ("oracle_mdm",)
    assert loaded.erp_endpoints == {"sap_isu": "https://erp.example.com/api"}


@pytest.mark.unit
def test_validate_connector_manifest_rejects_unsupported_vendor(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad.json"
    manifest_file.write_text(
        json.dumps({"hes": {"unknown_hes": {"base_url": "https://x.example.com"}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unsupported HES vendor"):
        validate_connector_manifest_file(manifest_file)


@pytest.mark.unit
def test_validate_connector_manifest_rejects_non_positive_max_rps(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad_rps.json"
    manifest_file.write_text(
        json.dumps({"hes": {"landis_gyr": {"base_url": "https://lg.example.com", "max_rps": 0}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="max_rps"):
        validate_connector_manifest_file(manifest_file)


def _decorator_name(node: ast.expr) -> str:
    target = node.func if isinstance(node, ast.Call) else node
    if isinstance(target, ast.Attribute):
        prefix = _decorator_name(target.value)
        return f"{prefix}.{target.attr}" if prefix else target.attr
    if isinstance(target, ast.Name):
        return target.id
    return ""


@pytest.mark.unit
def test_every_energy_activity_defn_declares_activity_tier() -> None:
    """AST guard: every @activity.defn in solutions/energy MUST declare @activity_tier(...)."""
    energy_src = Path(__file__).resolve().parents[4] / "src" / "energy"
    missing: list[str] = []
    for py_file in sorted(energy_src.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            dec_names = {_decorator_name(d) for d in node.decorator_list}
            if "activity.defn" in dec_names and "activity_tier" not in dec_names:
                rel = py_file.relative_to(energy_src)
                missing.append(f"{rel}:{node.lineno} ({node.name})")
    assert missing == [], f"@activity.defn missing @activity_tier: {missing}"


@pytest.mark.unit
def test_every_energy_workflow_defn_declares_workflow_tier() -> None:
    """AST guard: every @workflow.defn in solutions/energy MUST declare @workflow_tier(...)."""
    energy_src = Path(__file__).resolve().parents[4] / "src" / "energy"
    missing: list[str] = []
    for py_file in sorted(energy_src.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef):
                continue
            dec_names = {_decorator_name(d) for d in node.decorator_list}
            if "workflow.defn" in dec_names and "workflow_tier" not in dec_names:
                rel = py_file.relative_to(energy_src)
                missing.append(f"{rel}:{node.lineno} ({node.name})")
    assert missing == [], f"@workflow.defn missing @workflow_tier: {missing}"
