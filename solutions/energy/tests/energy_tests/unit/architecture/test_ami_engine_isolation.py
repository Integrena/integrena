"""Subprocess runtime isolation test verifying energy_ami imports zero connector/adapter SDKs."""

from __future__ import annotations

import subprocess
import sys

import pytest


@pytest.mark.unit
def test_ami_engine_imports_zero_connector_adapters() -> None:
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys, energy.domain.vee.ports, energy.domain.vee.engine_rules, "
                "energy.domain.vee.pipeline, energy.domain.vee.coalescer, energy.domain.vee.registry, "
                "energy.domain.vee.schemas; "
                "forbidden = ('obstore', 'pyiceberg', 'duckdb', 'lxml', 'httpx', 'zstandard', "
                "'sqlalchemy', 'connectors.runtime', 'energy.use_cases', 'http_client', 'sftp', 'storage.adapters'); "
                "loaded = [m for m in forbidden if m in sys.modules]; "
                "assert not loaded, f'Unexpected connector imports: {loaded}'"
            ),
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
