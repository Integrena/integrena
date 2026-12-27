"""Pure unit tests for standalone Shopify-style GridTwinSettings (GRIDTWIN_* only)."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from gridtwin.control.settings import GridTwinObjectStoreScheme, GridTwinSettings
from gridtwin.server import create_gridtwin_app
from gridtwin.world import (
    DEFAULT_LOCAL_SIMULATOR_SCALE,
    DEFAULT_LOCAL_SIMULATOR_SEED,
    FleetScale,
)


@pytest.mark.unit
def test_settings_default_to_standalone_in_memory_mode() -> None:
    settings = GridTwinSettings.from_env({})
    assert settings.env == "local"
    assert settings.scale is DEFAULT_LOCAL_SIMULATOR_SCALE
    assert settings.seed == DEFAULT_LOCAL_SIMULATOR_SEED
    assert settings.auto_tick is False
    assert settings.state_path is None
    assert settings.sftp_drop_dir is None
    assert settings.admin_token is None
    assert settings.kafka_bootstrap_servers is None
    assert settings.object_store_endpoint is None
    assert settings.object_store_scheme is GridTwinObjectStoreScheme.S3


@pytest.mark.unit
def test_settings_ignore_integrena_core_infrastructure_env_vars() -> None:
    settings = GridTwinSettings.from_env(
        {
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "localhost:19092",
            "INTEGRENA_OBJECT_STORE_ENDPOINT": "http://localhost:9000",
            "INTEGRENA_OBJECT_STORE_BUCKET": "core-prod-bucket",
        }
    )
    assert settings.kafka_bootstrap_servers is None
    assert settings.object_store_endpoint is None


@pytest.mark.unit
def test_settings_parse_explicit_gridtwin_overrides() -> None:
    settings = GridTwinSettings.from_env(
        {
            "GRIDTWIN_ENV": "staging",
            "GRIDTWIN_SCALE": "mini",
            "GRIDTWIN_SEED": "777",
            "GRIDTWIN_AUTO_TICK": "true",
            "GRIDTWIN_STATE_PATH": "/tmp/gridtwin-state.json",
            "GRIDTWIN_SFTP_DROP_DIR": "/tmp/gridtwin-sftp",
            "GRIDTWIN_ADMIN_TOKEN": "top-secret-token",
            "GRIDTWIN_KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
            "GRIDTWIN_KAFKA_CLIENT_ID": "gridtwin-demo",
            "GRIDTWIN_OBJECT_STORE_ENDPOINT": "memory://gridtwin-test",
            "GRIDTWIN_OBJECT_STORE_SCHEME": "gcs",
            "GRIDTWIN_OBJECT_STORE_BUCKET": "demo-bronze",
            "GRIDTWIN_OBJECT_STORE_ACCESS_KEY": "demo-key",
            "GRIDTWIN_OBJECT_STORE_SECRET_KEY": "demo-secret",
            "GRIDTWIN_OBJECT_STORE_REGION": "eu-west-1",
            "GRIDTWIN_OBJECT_STORE_ALLOW_HTTP": "false",
        }
    )
    assert settings.env == "staging"
    assert settings.scale is FleetScale.MINI
    assert settings.seed == 777
    assert settings.auto_tick is True
    assert settings.state_path == Path("/tmp/gridtwin-state.json")
    assert settings.sftp_drop_dir == Path("/tmp/gridtwin-sftp")
    assert settings.admin_token == "top-secret-token"
    assert settings.kafka_bootstrap_servers == "kafka:9092"
    assert settings.kafka_client_id == "gridtwin-demo"
    assert settings.object_store_endpoint == "memory://gridtwin-test"
    assert settings.object_store_scheme is GridTwinObjectStoreScheme.GCS
    assert settings.object_store_bucket == "demo-bronze"
    assert settings.object_store_region == "eu-west-1"
    assert settings.object_store_allow_http is False

    rendered = repr(settings)
    assert "top-secret-token" not in rendered
    assert "demo-key" not in rendered
    assert "demo-secret" not in rendered


@pytest.mark.unit
def test_settings_resolve_eso_secret_files_across_k8s_dotdata_symlink(tmp_path: Path) -> None:
    backing_dir = tmp_path / "..2026_12_27_00_00"
    backing_dir.mkdir()
    (backing_dir / "admin_token").write_text("eso-admin-tok\n", encoding="utf-8")
    (backing_dir / "s3_key").write_text("eso-access-key\n", encoding="utf-8")
    (backing_dir / "s3_secret").write_text("eso-secret-key\n", encoding="utf-8")

    dotdata = tmp_path / "..data"
    dotdata.symlink_to(backing_dir)
    admin_link = tmp_path / "admin_token"
    key_link = tmp_path / "s3_key"
    secret_link = tmp_path / "s3_secret"
    admin_link.symlink_to(dotdata / "admin_token")
    key_link.symlink_to(dotdata / "s3_key")
    secret_link.symlink_to(dotdata / "s3_secret")

    settings = GridTwinSettings.from_env(
        {
            "GRIDTWIN_ADMIN_TOKEN": "ignored-inline-fallback",
            "GRIDTWIN_ADMIN_TOKEN_FILE": str(admin_link),
            "GRIDTWIN_OBJECT_STORE_ACCESS_KEY_FILE": str(key_link),
            "GRIDTWIN_OBJECT_STORE_SECRET_KEY_FILE": str(secret_link),
        }
    )
    assert settings.admin_token == "eso-admin-tok"
    assert settings.object_store_access_key == "eso-access-key"
    assert settings.object_store_secret_key == "eso-secret-key"


@pytest.mark.unit
def test_settings_reject_missing_secret_file(tmp_path: Path) -> None:
    missing = tmp_path / "does-not-exist"
    with pytest.raises(ValueError, match="GRIDTWIN_ADMIN_TOKEN_FILE"):
        GridTwinSettings.from_env({"GRIDTWIN_ADMIN_TOKEN_FILE": str(missing)})


@pytest.mark.unit
def test_settings_reject_invalid_scale() -> None:
    with pytest.raises(ValueError, match="GRIDTWIN_SCALE"):
        GridTwinSettings.from_env({"GRIDTWIN_SCALE": "MEGA"})


@pytest.mark.unit
def test_settings_reject_invalid_seed() -> None:
    with pytest.raises(ValueError, match="GRIDTWIN_SEED"):
        GridTwinSettings.from_env({"GRIDTWIN_SEED": "not-an-int"})


@pytest.mark.unit
def test_settings_reject_invalid_boolean() -> None:
    with pytest.raises(ValueError, match="GRIDTWIN_AUTO_TICK"):
        GridTwinSettings.from_env({"GRIDTWIN_AUTO_TICK": "maybe"})


@pytest.mark.unit
def test_settings_reject_invalid_object_store_scheme() -> None:
    with pytest.raises(ValueError, match="GRIDTWIN_OBJECT_STORE_SCHEME"):
        GridTwinSettings.from_env({"GRIDTWIN_OBJECT_STORE_SCHEME": "ftp"})


@pytest.mark.unit
def test_server_respects_injected_settings_without_external_broker() -> None:
    settings = GridTwinSettings.from_env(
        {
            "GRIDTWIN_SCALE": "MINI",
            "GRIDTWIN_OBJECT_STORE_ENDPOINT": "memory://gridtwin-unit",
            "INTEGRENA_KAFKA_BOOTSTRAP_SERVERS": "localhost:19092",
        }
    )
    app = create_gridtwin_app(settings=settings)
    assert app.state.kafka_configured is False
    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["integrations"] == {
            "kafka": False,
            "object_store": True,
            "sftp_drop": False,
        }


@pytest.mark.unit
def test_server_refuses_injected_production_settings() -> None:
    prod_settings = GridTwinSettings.from_env({"GRIDTWIN_ENV": "production"})
    with pytest.raises(RuntimeError, match="GRIDTWIN_ENV"):
        create_gridtwin_app(settings=prod_settings)


@pytest.mark.unit
def test_server_fails_fast_on_invalid_explicit_bronze_storage() -> None:
    bad_settings = GridTwinSettings(
        scale=FleetScale.MINI,
        object_store_endpoint="http://minio.data-services.svc.cluster.local:9000",
        object_store_bucket="",
    )
    with pytest.raises(ValueError, match="bucket"):
        create_gridtwin_app(settings=bad_settings)
