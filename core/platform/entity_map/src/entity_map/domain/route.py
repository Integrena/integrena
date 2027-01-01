"""Pure domain model for cross-app EntitySyncRoute propagation and conflict policies."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from entity_map.domain.enums import (
    ConflictPolicy,
    EntityMapIdPrefix,
    EntitySyncDispatchMode,
    GemOperation,
    SyncDirection,
)
from seedwork import DomainError, Result, ValidationError, generate_id, require_aware_utc

_DEFAULT_OPERATIONS: tuple[GemOperation, ...] = (
    GemOperation.CREATE,
    GemOperation.UPDATE,
    GemOperation.DELETE,
)


@dataclass(frozen=True)
class EntitySyncRoute:
    """Declarative cross-app sync policy between two connections for one canonical entity type."""

    id: str
    name: str
    entity_type: str
    source_connection_id: str
    target_connection_id: str
    sync_direction: SyncDirection
    allowed_operations: tuple[GemOperation, ...]
    synced_fields: tuple[str, ...]
    field_owners: tuple[tuple[str, str], ...]
    conflict_policy: ConflictPolicy
    dispatch_mode: EntitySyncDispatchMode
    parent_entity_type: str | None
    is_enabled: bool
    created_at_utc: datetime
    updated_at_utc: datetime

    @classmethod
    def create(
        cls,
        *,
        name: str,
        entity_type: str,
        source_connection_id: str,
        target_connection_id: str,
        now_utc: datetime,
        sync_direction: SyncDirection = SyncDirection.ONE_WAY,
        allowed_operations: Sequence[GemOperation] = _DEFAULT_OPERATIONS,
        synced_fields: Sequence[str] = (),
        field_owners: Mapping[str, str] | None = None,
        conflict_policy: ConflictPolicy = ConflictPolicy.FIELD_OWNERSHIP,
        dispatch_mode: EntitySyncDispatchMode = EntitySyncDispatchMode.FAST_STREAM,
        parent_entity_type: str | None = None,
        is_enabled: bool = True,
        route_id: str | None = None,
    ) -> Result[EntitySyncRoute, DomainError]:
        clean_name = name.strip()
        clean_type = entity_type.strip().upper()
        src_conn = source_connection_id.strip()
        tgt_conn = target_connection_id.strip()
        if not clean_name or len(clean_name) > 160:
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_ROUTE",
                    message="Sync route name must be 1..160 characters.",
                    remediation_hint="Provide a descriptive App-to-App workflow name.",
                )
            )
        if not clean_type or len(clean_type) > 64 or not src_conn or not tgt_conn:
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_ROUTE",
                    message="entity_type, source_connection_id, and target_connection_id are required.",
                    remediation_hint="Specify valid entity type and distinct source/target connections.",
                )
            )
        if src_conn == tgt_conn:
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_ROUTE_SELF_LOOP",
                    message="source_connection_id and target_connection_id must be different.",
                    remediation_hint="Configure cross-app routes between two distinct connections.",
                )
            )
        ops = tuple(dict.fromkeys(allowed_operations))
        if not ops:
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_ROUTE",
                    message="allowed_operations must contain at least one CRUD operation.",
                    remediation_hint="Include CREATE, UPDATE, or DELETE in allowed_operations.",
                )
            )
        ts_err = require_aware_utc(now_utc, "now_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_now = now_utc.astimezone(UTC)
        clean_fields = tuple(sorted({f.strip() for f in synced_fields if f.strip()}))
        clean_owners = tuple(
            sorted(
                (k.strip(), v.strip())
                for k, v in (field_owners or {}).items()
                if k.strip() and v.strip()
            )
        )
        clean_parent = (
            parent_entity_type.strip().upper()
            if parent_entity_type and parent_entity_type.strip()
            else None
        )
        return Result.ok(
            cls(
                id=(
                    route_id.strip()
                    if route_id and route_id.strip()
                    else generate_id(EntityMapIdPrefix.ENTITY_SYNC_ROUTE)
                ),
                name=clean_name,
                entity_type=clean_type,
                source_connection_id=src_conn,
                target_connection_id=tgt_conn,
                sync_direction=sync_direction,
                allowed_operations=ops,
                synced_fields=clean_fields,
                field_owners=clean_owners,
                conflict_policy=conflict_policy,
                dispatch_mode=dispatch_mode,
                parent_entity_type=clean_parent,
                is_enabled=is_enabled,
                created_at_utc=utc_now,
                updated_at_utc=utc_now,
            )
        )

    @property
    def field_owners_map(self) -> dict[str, str]:
        return dict(self.field_owners)

    def allows_operation(self, operation: GemOperation) -> bool:
        return operation in self.allowed_operations

    def resolve_target_for(self, incoming_connection_id: str) -> str | None:
        """Return target connection_id if this route propagates changes from incoming_connection_id."""
        if not self.is_enabled:
            return None
        if incoming_connection_id == self.source_connection_id:
            return self.target_connection_id
        if (
            self.sync_direction is SyncDirection.TWO_WAY
            and incoming_connection_id == self.target_connection_id
        ):
            return self.source_connection_id
        return None

    def with_enabled(
        self, *, is_enabled: bool, updated_at_utc: datetime
    ) -> Result[EntitySyncRoute, DomainError]:
        ts_err = require_aware_utc(updated_at_utc, "updated_at_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        utc_ts = updated_at_utc.astimezone(UTC)
        if utc_ts < self.updated_at_utc:
            return Result.fail(
                ValidationError(
                    code="INVALID_TIMESTAMP_ORDER",
                    message="updated_at_utc cannot precede EntitySyncRoute.updated_at_utc.",
                    remediation_hint="Provide a monotonic UTC timestamp.",
                )
            )
        return Result.ok(replace(self, is_enabled=is_enabled, updated_at_utc=utc_ts))


__all__ = ["EntitySyncRoute"]
