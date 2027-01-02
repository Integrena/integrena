"""Production lifespan composition root tests for create_production_app startup/teardown."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api import ApiRuntime, create_production_app
from api._lifespan_authz import build_authz_runtime
from authz import InMemoryAuthzDirectory
from config import RuntimeSettings
from security import SsrfPolicy


def _write_manifest(tmp_path: Path, *, name: str = "Platform Root") -> Path:
    manifest_path = tmp_path / "authz_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "org_units": [
                    {
                        "org_unit_id": "opco_root",
                        "name": name,
                        "level": "OPERATING_COMPANY",
                        "hierarchy_path": "opco_root",
                    }
                ],
                "principals": [],
            }
        ),
        encoding="utf-8",
    )
    return manifest_path


@pytest.mark.unit
def test_create_production_app_lifespan_wires_adapters_resets_on_shutdown(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path, name="Acme Power")
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "energy",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-test",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    assert app.title == "Integrena Energy Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.authz_runtime is not None
        assert runtime.platform_ops_store is not None
        assert runtime.object_storage is not None
        assert runtime.replay_coordinator is not None
        assert runtime.pipeline_catalog is not None
        assert runtime.connection_health is not None
        assert runtime.module_catalog is not None
        assert runtime.module_catalog.module_names == ("energy",)
        assert "energy" in runtime.module_extensions.module_state
        assert runtime.policy_registry is runtime.module_catalog.policy_type_registry
        assert runtime.discovery_connector is not None
    assert app.state.api_host.authz_runtime is None


@pytest.mark.unit
def test_create_production_app_platform_only_mode_wires_empty_bundle(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-prod-platform-only",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
        }
    )
    app = create_production_app(settings=settings)
    assert app.title == "Integrena Operations Cockpit API"
    with TestClient(app) as client:
        assert client.get("/healthz").status_code == 200
        runtime = app.state.api_host
        assert runtime.module_catalog is not None
        assert runtime.module_catalog.module_names == ()
        assert runtime.module_catalog.workflow_catalog == ()
        assert runtime.module_catalog.pipeline_specs == ()
    assert app.state.api_host.authz_runtime is None


@pytest.mark.unit
def test_create_production_app_shares_single_ssrf_policy_with_oidc_verifier(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "dev",
            "INTEGRENA_INSTANCE_ID": "onprem-utility-cell",
            "INTEGRENA_ENABLED_MODULES": "",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://integrena:dev@127.0.0.1:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.integrena-platform.svc.cluster.local:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.integrena-platform.svc.cluster.local:9093",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-oidc-ssrf-test",
            "INTEGRENA_OBJECT_STORE_BUCKET": "integrena-bronze",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
            "INTEGRENA_OIDC_ISSUER_URL": "https://idp.utility.example/realms/integrena",
            "INTEGRENA_OIDC_JWKS_URI": (
                "https://keycloak.integrena-platform.svc.cluster.local/realms/integrena"
                "/protocol/openid-connect/certs"
            ),
            "INTEGRENA_OIDC_AUDIENCE": "integrena-api",
            "INTEGRENA_EGRESS_ALLOW_PRIVATE_IPS": "true",
            "INTEGRENA_EGRESS_ALLOWED_HOSTS": "keycloak.integrena-platform.svc.cluster.local",
            "INTEGRENA_EGRESS_ALLOWED_CIDRS": "10.96.0.0/12",
        }
    )
    ssrf_policy = SsrfPolicy.from_cell_config(
        allow_http=False,
        allow_loopback=False,
        allow_private_ips=settings.egress_allow_private_ips,
        allowed_hosts=settings.egress_allowed_hosts,
        allowed_cidrs=settings.egress_allowed_cidrs,
    )
    token_verifier, _authz_runtime = build_authz_runtime(
        resolved=settings,
        ssrf_policy=ssrf_policy,
        module_catalog=ApiRuntime(authz_runtime=None).resolved_module_catalog(),
        directory=InMemoryAuthzDirectory(org_units=(), principals=()),
        policy_rules=(),
        tenancy_bundle=None,
    )
    assert token_verifier._options.ssrf_policy is ssrf_policy
    assert ssrf_policy.allow_http is False
    assert ssrf_policy.allow_loopback is False
    assert ssrf_policy.allow_private_ips is True
    assert "keycloak.integrena-platform.svc.cluster.local" in ssrf_policy.allowed_hosts
    assert any(str(cidr) == "10.96.0.0/12" for cidr in ssrf_policy.allowed_cidrs)

    app = create_production_app(settings=settings)
    with TestClient(app):
        runtime = app.state.api_host
        assert runtime.ssrf_policy is not None
        assert runtime.ssrf_policy.allow_private_ips is True
        assert runtime.ssrf_policy.allow_http is False


@pytest.mark.unit
def test_create_production_app_defaults_ssrf_policy_private_ips_fail_closed(
    tmp_path: Path,
) -> None:
    manifest_path = _write_manifest(tmp_path)
    settings = RuntimeSettings.from_env(
        {
            "INTEGRENA_ENV": "prod",
            "INTEGRENA_INSTANCE_ID": "cloud-prod-cell",
            "INTEGRENA_ENABLED_MODULES": "",
            "INTEGRENA_DATABASE_URL": "postgresql+asyncpg://integrena:prod@db.example:5432/integrena",
            "INTEGRENA_TEMPORAL_ADDRESS": "temporal.example:7233",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "kafka.example:9093",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "memory://integrena-default-ssrf-test",
            "INTEGRENA_OBJECT_STORE_BUCKET": "integrena-bronze",
            "INTEGRENA_AUTHZ_MANIFEST_PATH": str(manifest_path),
            "INTEGRENA_SECRETS_DIR": str(tmp_path),
            "INTEGRENA_OIDC_ISSUER_URL": "https://login.microsoftonline.com/tenant/v2.0",
            "INTEGRENA_OIDC_JWKS_URI": "https://login.microsoftonline.com/tenant/discovery/v2.0/keys",
            "INTEGRENA_OIDC_AUDIENCE": "integrena-api",
        }
    )
    app = create_production_app(settings=settings)
    with TestClient(app):
        runtime = app.state.api_host
        assert runtime.ssrf_policy is not None
        assert runtime.ssrf_policy.allow_http is False
        assert runtime.ssrf_policy.allow_loopback is False
        assert runtime.ssrf_policy.allow_private_ips is False
