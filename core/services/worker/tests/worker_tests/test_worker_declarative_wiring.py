"""Pure unit tests for automatic egress discovery and Layer-1 stream correlation wiring."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from connections import (
    ConnectionEntityConfig,
    ConnectionProtocol,
    ConnectionRepositoryPort,
    ConnectionSpec,
    ConnectionStatus,
)
from correlation import (
    CorrelationRepositoryPort,
    PlatformStreamCorrelationResolver,
    WorkflowCorrelation,
)
from runtime import ModuleManifest, StreamTriggerSpec
from seedwork import DomainError, JsonDict, Result
from temporal import StreamDispatchMode, WorkflowTaskQueue
from worker.declarative_wiring import (
    auto_bind_stream_correlation_resolvers,
    discover_manifest_egress_slugs,
    load_generic_manifest_egress,
    validate_generic_manifest_egress_json,
)

_NOW = datetime(2026, 6, 1, 18, 0, 0, tzinfo=UTC)


class _StubConnectionRepo(ConnectionRepositoryPort):
    def __init__(self, connections: tuple[ConnectionSpec, ...]) -> None:
        self._connections = connections

    async def list_connections(self) -> tuple[ConnectionSpec, ...]:
        return self._connections

    async def get_by_id(self, connection_id: str) -> ConnectionSpec | None:
        return next((c for c in self._connections if c.id == connection_id), None)

    async def get_by_slug(self, slug: str) -> ConnectionSpec | None:
        return next((c for c in self._connections if c.slug == slug), None)

    async def save_connection(self, spec: ConnectionSpec) -> Result[ConnectionSpec, DomainError]:
        return Result.ok(spec)

    async def delete_connection(self, connection_id: str) -> Result[bool, DomainError]:
        return Result.ok(False)

    async def list_entities(self, connection_id: str) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def list_all_entities(self) -> tuple[ConnectionEntityConfig, ...]:
        return ()

    async def get_entity_by_id(self, entity_id: str) -> ConnectionEntityConfig | None:
        return None

    async def save_entity(
        self, entity: ConnectionEntityConfig
    ) -> Result[ConnectionEntityConfig, DomainError]:
        return Result.ok(entity)

    async def record_entity_sync_progress(
        self,
        *,
        entity_id: str,
        checkpoint_cursor: str | None,
        records_synced_delta: int,
        synced_at_utc: datetime,
    ) -> Result[ConnectionEntityConfig, DomainError]:
        raise NotImplementedError

    async def delete_entity(self, entity_id: str) -> Result[bool, DomainError]:
        return Result.ok(False)


class _StubCorrelationRepo(CorrelationRepositoryPort):
    async def register(
        self, correlation: WorkflowCorrelation
    ) -> Result[WorkflowCorrelation, DomainError]:
        return Result.ok(correlation)

    async def attach_secondary_key(
        self,
        *,
        module_name: str,
        correlation_key: str,
        secondary_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[WorkflowCorrelation | None, DomainError]:
        return Result.ok(None)

    async def mark_terminal(
        self,
        *,
        module_name: str,
        correlation_key: str,
        updated_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        return Result.ok(False)

    async def get_by_id(self, correlation_id: str) -> WorkflowCorrelation | None:
        return None

    async def find_by_key(
        self,
        *,
        correlation_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        return None

    async def find_by_secondary_key(
        self,
        *,
        secondary_key: str,
        module_name: str | None = None,
        connection_id: str | None = None,
        vendor: str | None = None,
    ) -> WorkflowCorrelation | None:
        return None

    async def list_active_by_group_key(
        self,
        *,
        group_key: str,
        module_name: str | None = None,
        signal_name: str | None = None,
    ) -> tuple[WorkflowCorrelation, ...]:
        return ()

    async def record_late_signal(
        self,
        *,
        correlation_id: str,
        payload: JsonDict | None = None,
        received_at_utc: datetime | None = None,
    ) -> Result[bool, DomainError]:
        return Result.ok(False)

    async def prune_expired(
        self,
        *,
        cutoff_utc: datetime,
        batch_size: int = 1000,
    ) -> Result[int, DomainError]:
        return Result.ok(0)


@pytest.mark.unit
@pytest.mark.asyncio
async def test_discover_manifest_egress_slugs_filters_active_categories() -> None:
    manifest = ModuleManifest(
        name="demo",
        egress_connection_categories=frozenset({"HES"}),
    )
    active_hes = ConnectionSpec(
        id="conn_1",
        name="Zonos Prod",
        slug="zonos-prod",
        category="HES",
        vendor="zonos",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9100",
        status=ConnectionStatus.ACTIVE,
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )
    inactive_hes = ConnectionSpec(
        id="conn_2",
        name="Itron Disabled",
        slug="itron-disabled",
        category="HES",
        vendor="itron",
        protocol=ConnectionProtocol.REST,
        endpoint_url="http://localhost:9101",
        status=ConnectionStatus.DISABLED,
        created_at_utc=_NOW,
        updated_at_utc=_NOW,
    )
    slugs = await discover_manifest_egress_slugs(
        (manifest,),
        _StubConnectionRepo((active_hes, inactive_hes)),
    )
    assert slugs == ("zonos",)


@pytest.mark.unit
def test_auto_bind_stream_correlation_resolvers_wires_signal_triggers() -> None:
    manifest = ModuleManifest(
        name="demo",
        stream_triggers=(
            StreamTriggerSpec(
                trigger_name="cmd_callbacks",
                topic="callbacks",
                consumer_group="cg-cb",
                workflow_type_name="demo.CommandWorkflow",
                task_queue=WorkflowTaskQueue.DEFAULT,
                dispatch_mode=StreamDispatchMode.SIGNAL_WORKFLOW,
                signal_name="command_result",
                correlation_key_path="command_id",
                fallback_correlation_key_paths=("vendor_cmd_id",),
                vendor_key_path="vendor",
            ),
        ),
    )
    resolvers = auto_bind_stream_correlation_resolvers((manifest,), _StubCorrelationRepo())
    assert "cmd_callbacks" in resolvers
    assert isinstance(resolvers["cmd_callbacks"], PlatformStreamCorrelationResolver)


@pytest.mark.unit
def test_load_generic_manifest_egress_reads_manifest_categories_only(tmp_path: Path) -> None:
    manifest_file = tmp_path / "connectors.json"
    manifest_file.write_text(
        json.dumps(
            {
                "alpha": {
                    "vendor_a": {"base_url": "https://a.example.com", "max_rps": 12.5},
                    "vendor_b": {"base_url": "https://b.example.com"},
                },
                "beta": {
                    "vendor_c": {"base_url": "https://c.example.com", "max_rps": 3},
                },
            }
        ),
        encoding="utf-8",
    )
    parsed = validate_generic_manifest_egress_json(manifest_file)
    assert set(parsed.keys()) == {"alpha", "beta"}
    manifest = ModuleManifest(name="demo", egress_connection_categories=frozenset({"ALPHA"}))
    slugs, rate_limits = load_generic_manifest_egress(manifest_file, (manifest,))
    assert slugs == ("vendor_a", "vendor_b")
    assert rate_limits == {"vendor_a": 12.5, "vendor_c": 3.0}


@pytest.mark.unit
def test_validate_generic_manifest_egress_json_rejects_non_positive_rps(tmp_path: Path) -> None:
    manifest_file = tmp_path / "bad.json"
    manifest_file.write_text(
        json.dumps({"alpha": {"vendor_a": {"max_rps": 0}}}),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="max_rps"):
        validate_generic_manifest_egress_json(manifest_file)
