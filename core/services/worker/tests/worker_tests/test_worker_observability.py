"""Layer-1 unit tests for worker CLI observability lifecycle."""

from __future__ import annotations

import pytest

from worker.runner import main


@pytest.mark.unit
def test_worker_check_config_skips_otlp_exporter_startup() -> None:
    exit_code = main(
        ["temporal", "--tier", "default", "--check-config"],
        environ={
            "INTEGRENA_ENV": "local",
            "INTEGRENA_ENABLED_MODULES": "",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:1",
            "OTEL_METRIC_EXPORT_INTERVAL": "not-an-integer",
        },
    )
    assert exit_code == 0
