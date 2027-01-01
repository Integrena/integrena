"""Layer-1 API tests for GEM Explorer, Sync Route CRUD, PII audit-first guard, and Initial Push."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import cast

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from api.ports import ApiRuntime, IngressTemporalDispatcherPort
from audit import OperatorAuditEntry
from authz import PlatformCapability
from config import RuntimeSettings
from entity_map.domain import (
    EntitySyncRoute,
    GemOperation,
    GlobalEntityMapEntry,
    SyncDirection,
)
from entity_map.testing import InMemoryEntitySyncRouteRepository, InMemoryGlobalEntityMapRepository
from entity_sync import (
    WORKFLOW_ENTITY_INITIAL_PUSH,
    EntityAppRowDto,
    EntityCrudInboundCommand,
    EntitySyncOutboundIntent,
    ParentEntityRef,
    PiiMaskers,
    SyncableEntityAdapterPort,
    SyncableEntityRecord,
    build_syncable_entity_registry,
)
from seedwork import DomainError, JsonDict, Result, TransientError

from ._workflow_test_fakes import StubAuthzRuntime, StubOpsStore

_NOW = datetime(2027, 1, 1, 10, 0, tzinfo=UTC)


class _StubSyncAdapter(SyncableEntityAdapterPort):
    def __init__(
        self, *, entity_type: str, contains_pii: bool, rows: list[SyncableEntityRecord]
    ) -> None:
        self._entity_type = entity_type
        self._contains_pii = contains_pii
        self._rows = list(rows)

    @property
    def entity_type(self) -> str:
        return self._entity_type

    @property
    def natural_key_field(self) -> str:
        return "code"

    @property
    def contains_pii(self) -> bool:
        return self._contains_pii

    @property
    def all_sync_fields(self) -> tuple[str, ...]:
        return ("code", "full_name")

    @property
    def outbound_endpoints(self) -> dict[str, str]:
        return {}

    def extract_parent_ref(self, payload: JsonDict) -> ParentEntityRef | None:
        _ = payload
        return None

    def project_inbound_fields(
        self, cmd: EntityCrudInboundCommand
    ) -> Result[JsonDict, DomainError]:
        return Result.ok(dict(cmd.payload))

    async def find_group_id_by_natural_key(self, natural_key: str) -> str | None:
        return next((r.group_id for r in self._rows if r.natural_key == natural_key), None)

    async def get_by_connection_external(
        self, *, connection_id: str, external_id: str
    ) -> SyncableEntityRecord | None:
        return next(
            (
                r
                for r in self._rows
                if r.source_connection_id == connection_id and r.external_entity_id == external_id
            ),
            None,
        )

    async def upsert_inbound(
        self,
        cmd: EntityCrudInboundCommand,
        *,
        group_id: str,
        now_utc: datetime,
        existing_id: str | None,
    ) -> Result[SyncableEntityRecord, DomainError]:
        raise NotImplementedError

    async def upsert_outbound_target(
        self,
        intent: EntitySyncOutboundIntent,
        *,
        target_external_id: str,
        existing_id: str | None,
        now_utc: datetime,
    ) -> Result[SyncableEntityRecord, DomainError]:
        raise NotImplementedError

    async def list_by_group(self, group_id: str) -> list[SyncableEntityRecord]:
        return [r for r in self._rows if r.group_id == group_id]

    async def tombstone_by_group(
        self, *, group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = (group_id, now_utc)
        return Result.ok(0)

    async def reassign_group(
        self, *, from_group_id: str, to_group_id: str, now_utc: datetime
    ) -> Result[int, DomainError]:
        _ = now_utc
        moved = 0
        for idx, row in enumerate(self._rows):
            if row.group_id == from_group_id:
                self._rows[idx] = replace(row, group_id=to_group_id, is_primary=False)
                moved += 1
        return Result.ok(moved)

    async def list_page_after(
        self, *, after_id: str | None, limit: int
    ) -> list[SyncableEntityRecord]:
        _ = (after_id, limit)
        return list(self._rows)

    def serialize_app_row(
        self, record: SyncableEntityRecord, *, masked: bool, maskers: PiiMaskers | None = None
    ) -> EntityAppRowDto:
        name = str(record.sync_fields.get("full_name") or "")
        if masked and self._contains_pii:
            name = maskers.mask_name(name) if maskers is not None else "***"
        return EntityAppRowDto.from_record(record, {"code": record.natural_key, "full_name": name})


class _RecordingIngressDispatcher:
    def __init__(self) -> None:
        self.started: list[tuple[str, str, JsonDict]] = []

    async def start_command_workflow(
        self, *, workflow_type: str, workflow_id: str, payload: JsonDict
    ) -> Result[str, DomainError]:
        self.started.append((workflow_type, workflow_id, payload))
        return Result.ok(workflow_id)


class _FailingAuditOpsStore(StubOpsStore):
    async def append_audit_log(
        self, entry: OperatorAuditEntry
    ) -> Result[OperatorAuditEntry, DomainError]:
        _ = entry
        return Result.fail(
            TransientError(code="AUDIT_STORE_DOWN", message="Audit store unavailable")
        )


async def _build_client(
    *,
    caps: set[PlatformCapability],
    with_adapters: bool = True,
    fail_audit: bool = False,
) -> tuple[
    TestClient, _RecordingIngressDispatcher, InMemoryEntitySyncRouteRepository, StubOpsStore
]:
    gem_repo = InMemoryGlobalEntityMapRepository()
    route_repo = InMemoryEntitySyncRouteRepository()
    dispatcher = _RecordingIngressDispatcher()
    ops_store = _FailingAuditOpsStore() if fail_audit else StubOpsStore()

    pii_row = SyncableEntityRecord(
        id="ig_row_p1",
        entity_type="PERSON",
        natural_key="P-100",
        lifecycle_status="ACTIVE",
        record_lifecycle_state="ACTIVE",
        sync_fields={"code": "P-100", "full_name": "Jane Doe"},
        group_id="ig_grp_p1",
        source_connection_id="conn_a",
        external_entity_id="EXT-P1",
        is_primary=True,
        updated_at_utc=_NOW,
    )
    asset_row = SyncableEntityRecord(
        id="ig_row_a1",
        entity_type="ASSET",
        natural_key="AST-100",
        lifecycle_status="ACTIVE",
        record_lifecycle_state="ACTIVE",
        sync_fields={"code": "AST-100", "full_name": "Transformer X"},
        group_id="ig_grp_a1",
        source_connection_id="conn_a",
        external_entity_id="EXT-A1",
        is_primary=True,
        updated_at_utc=_NOW,
    )
    if with_adapters:
        for row, ext_ent in ((pii_row, "Person"), (asset_row, "Asset")):
            await gem_repo.upsert(
                GlobalEntityMapEntry.create(
                    group_id=row.group_id,
                    entity_type=row.entity_type,
                    canonical_row_id=row.id,
                    connection_id="conn_a",
                    external_system="app_a",
                    external_entity=ext_ent,
                    external_id=row.external_entity_id or "",
                    natural_key=row.natural_key,
                    now_utc=_NOW,
                ).unwrap()
            )
    adapters = (
        (
            _StubSyncAdapter(entity_type="PERSON", contains_pii=True, rows=[pii_row]),
            _StubSyncAdapter(entity_type="ASSET", contains_pii=False, rows=[asset_row]),
        )
        if with_adapters
        else ()
    )
    app = create_app(
        settings=RuntimeSettings.from_env(
            {"INTEGRENA_ENV": "local", "INTEGRENA_ENABLED_MODULES": ""}
        ),
        runtime=ApiRuntime(
            authz_runtime=StubAuthzRuntime(caps),
            platform_ops_store=ops_store,
            gem_repo=gem_repo,
            sync_route_repo=route_repo,
            syncable_entities=build_syncable_entity_registry(adapters),
            ingress_dispatcher=cast(IngressTemporalDispatcherPort, dispatcher),
        ),
    )
    return TestClient(app), dispatcher, route_repo, ops_store


@pytest.mark.unit
@pytest.mark.asyncio
async def test_gem_group_detail_masks_pii_fails_closed_on_audit_failure() -> None:
    client, _, _, _ = await _build_client(caps={PlatformCapability.OPS_VIEWER})
    r_masked = client.get(
        "/api/v1/entity-map/groups/ig_grp_p1",
        params={"entity_type": "PERSON"},
        headers={"Authorization": "Bearer tok"},
    )
    assert r_masked.status_code == 200
    assert r_masked.json()["app_records"][0]["fields"]["full_name"] != "Jane Doe"

    r_asset = client.get(
        "/api/v1/entity-map/groups/ig_grp_a1",
        params={"entity_type": "ASSET"},
        headers={"Authorization": "Bearer tok"},
    )
    assert r_asset.status_code == 200
    assert r_asset.json()["app_records"][0]["fields"]["full_name"] == "Transformer X"

    fail_client, _, _, _ = await _build_client(
        caps={PlatformCapability.OPS_VIEWER, PlatformCapability.PII_VIEWER},
        fail_audit=True,
    )
    r_fail = fail_client.get(
        "/api/v1/entity-map/groups/ig_grp_p1",
        params={"entity_type": "PERSON", "unmask_pii": "true"},
        headers={"Authorization": "Bearer tok"},
    )
    assert r_fail.status_code == 503


@pytest.mark.unit
@pytest.mark.asyncio
async def test_sync_route_crud_dispatches_scoped_initial_push() -> None:
    client, dispatcher, _, _ = await _build_client(
        caps={PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_REPLAY_ADMIN}
    )
    create_resp = client.post(
        "/api/v1/entity-sync-routes",
        json={
            "name": "Asset A to B",
            "entity_type": "ASSET",
            "source_connection_id": "conn_a",
            "target_connection_id": "conn_b",
            "sync_direction": "TWO_WAY",
            "allowed_operations": ["CREATE", "UPDATE"],
            "reason": "Enable 2-way asset sync",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert create_resp.status_code == 201
    route_id = create_resp.json()["id"]

    push_resp = client.post(
        f"/api/v1/entity-sync-routes/{route_id}/initial-push",
        json={
            "target_app_slug": "app_b",
            "target_external_entity": "Asset",
            "batch_size": 50,
            "reason": "Initial asset seed",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert push_resp.status_code == 202
    assert len(dispatcher.started) == 1
    wf_type, wf_id, payload = dispatcher.started[0]
    assert wf_type == WORKFLOW_ENTITY_INITIAL_PUSH
    assert wf_id.startswith(f"entity-sync:initial-push:asset:{route_id}:")
    assert payload["entity_type"] == "ASSET"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_platform_only_cell_rejects_unregistered_entity_initial_push() -> None:
    client, _, route_repo, _ = await _build_client(
        caps={PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_REPLAY_ADMIN},
        with_adapters=False,
    )
    route = EntitySyncRoute.create(
        name="orphan-route",
        entity_type="UNKNOWN_ENTITY",
        source_connection_id="conn_a",
        target_connection_id="conn_b",
        sync_direction=SyncDirection.ONE_WAY,
        allowed_operations=(GemOperation.CREATE,),
        now_utc=_NOW,
    ).unwrap()
    await route_repo.upsert_route(route)
    resp = client.post(
        f"/api/v1/entity-sync-routes/{route.id}/initial-push",
        json={
            "target_app_slug": "app_b",
            "target_external_entity": "Unknown",
            "reason": "Should fail closed",
        },
        headers={"Authorization": "Bearer tok"},
    )
    assert resp.status_code == 422
