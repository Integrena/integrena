"""Pure domain model for the GOLD-Standard Global Entity Map (GEM) crosswalk."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime

from entity_map.domain.enums import (
    EntityMapIdPrefix,
    GemLifecycleState,
    GemMatchStatus,
    GemOperation,
    GemSyncStatus,
)
from seedwork import (
    ConflictError,
    DomainError,
    Result,
    ValidationError,
    generate_id,
    is_valid_sha256,
    require_aware_utc,
)


def _clean_opt(value: str | None, *, max_len: int | None = None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None
    return stripped[:max_len] if max_len is not None else stripped


def _validate_monotonic_utc(
    ts: datetime, *, field_name: str, baseline: datetime
) -> Result[datetime, DomainError]:
    ts_err = require_aware_utc(ts, field_name)
    if ts_err is not None:
        return Result.fail(ts_err)
    utc_ts = ts.astimezone(UTC)
    if utc_ts < baseline:
        return Result.fail(
            ValidationError(
                code="INVALID_TIMESTAMP_ORDER",
                message=f"{field_name} cannot precede GlobalEntityMapEntry.updated_at_utc.",
                remediation_hint="Pass a monotonic UTC timestamp when mutating GEM state.",
            )
        )
    return Result.ok(utc_ts)


@dataclass(frozen=True)
class GlobalEntityMapEntry:
    """Directionless hub-and-spoke GEM crosswalk row (1 row per app per entity, 1-to-Many safe)."""

    id: str
    group_id: str
    entity_type: str
    canonical_row_id: str
    connection_id: str
    external_system: str
    external_entity: str
    external_id: str
    created_at_utc: datetime
    updated_at_utc: datetime
    natural_key: str | None = None
    parent_group_id: str | None = None
    is_origin: bool = False
    lifecycle_state: GemLifecycleState = GemLifecycleState.ACTIVE
    last_operation: GemOperation = GemOperation.CREATE
    match_status: GemMatchStatus = GemMatchStatus.MATCHED
    sync_status: GemSyncStatus = GemSyncStatus.SYNCED
    last_synced_hash: str | None = None
    external_version: str | None = None
    last_event_at_utc: datetime | None = None
    last_trace_id: str | None = None
    last_error_code: str | None = None
    last_error_summary: str | None = None
    last_synced_at_utc: datetime | None = None
    deleted_at_utc: datetime | None = None

    @classmethod
    def create(
        cls,
        *,
        entity_type: str,
        canonical_row_id: str,
        connection_id: str,
        external_system: str,
        external_entity: str,
        external_id: str,
        now_utc: datetime,
        group_id: str | None = None,
        natural_key: str | None = None,
        parent_group_id: str | None = None,
        is_origin: bool = False,
        lifecycle_state: GemLifecycleState = GemLifecycleState.ACTIVE,
        last_operation: GemOperation = GemOperation.CREATE,
        match_status: GemMatchStatus = GemMatchStatus.MATCHED,
        sync_status: GemSyncStatus = GemSyncStatus.SYNCED,
        last_synced_hash: str | None = None,
        external_version: str | None = None,
        last_event_at_utc: datetime | None = None,
        last_trace_id: str | None = None,
        last_error_code: str | None = None,
        last_error_summary: str | None = None,
        last_synced_at_utc: datetime | None = None,
        deleted_at_utc: datetime | None = None,
        entry_id: str | None = None,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        clean_type = str(entity_type).strip().upper()
        c_row = canonical_row_id.strip()
        conn_id = connection_id.strip()
        ext_sys = external_system.strip().lower()
        ext_ent = external_entity.strip()
        ext_id = external_id.strip()
        if (
            not clean_type
            or len(clean_type) > 64
            or not c_row
            or not conn_id
            or not ext_sys
            or not ext_ent
            or not ext_id
        ):
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message=(
                        "entity_type (<=64 chars), canonical_row_id, connection_id, "
                        "external_system, external_entity, and external_id must be non-empty."
                    ),
                    remediation_hint="Provide complete identifiers for GEM crosswalk registration.",
                )
            )
        ts_err = require_aware_utc(now_utc, "now_utc")
        if ts_err is not None:
            return Result.fail(ts_err)
        cleaned_hash: str | None = None
        if last_synced_hash is not None:
            cleaned_hash = last_synced_hash.strip().lower()
            if not is_valid_sha256(cleaned_hash):
                return Result.fail(
                    ValidationError(
                        code="INVALID_SYNC_HASH",
                        message="last_synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                        remediation_hint="Compute SHA-256 via compute_route_projected_hash().",
                    )
                )
        for raw_ts, name in (
            (last_synced_at_utc, "last_synced_at_utc"),
            (last_event_at_utc, "last_event_at_utc"),
            (deleted_at_utc, "deleted_at_utc"),
        ):
            if raw_ts is not None:
                opt_err = require_aware_utc(raw_ts, name)
                if opt_err is not None:
                    return Result.fail(opt_err)
        utc_now = now_utc.astimezone(UTC)
        resolved_del = deleted_at_utc.astimezone(UTC) if deleted_at_utc is not None else None
        if lifecycle_state is GemLifecycleState.DELETED and resolved_del is None:
            resolved_del = utc_now
        if lifecycle_state is not GemLifecycleState.DELETED and resolved_del is not None:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_TOMBSTONE",
                    message="deleted_at_utc may only be set when lifecycle_state is DELETED.",
                    remediation_hint="Use with_tombstone() to transition a GEM row to DELETED.",
                )
            )
        return Result.ok(
            cls(
                id=_clean_opt(entry_id) or generate_id(EntityMapIdPrefix.GLOBAL_ENTITY_MAP),
                group_id=_clean_opt(group_id) or generate_id(EntityMapIdPrefix.ENTITY_GROUP),
                entity_type=clean_type,
                canonical_row_id=c_row,
                connection_id=conn_id,
                external_system=ext_sys,
                external_entity=ext_ent,
                external_id=ext_id,
                created_at_utc=utc_now,
                updated_at_utc=utc_now,
                natural_key=_clean_opt(natural_key, max_len=256),
                parent_group_id=_clean_opt(parent_group_id, max_len=64),
                is_origin=is_origin,
                lifecycle_state=lifecycle_state,
                last_operation=last_operation,
                match_status=match_status,
                sync_status=sync_status,
                last_synced_hash=cleaned_hash,
                external_version=_clean_opt(external_version, max_len=128),
                last_event_at_utc=(
                    last_event_at_utc.astimezone(UTC) if last_event_at_utc is not None else None
                ),
                last_trace_id=_clean_opt(last_trace_id, max_len=128),
                last_error_code=_clean_opt(last_error_code, max_len=64),
                last_error_summary=_clean_opt(last_error_summary, max_len=512),
                last_synced_at_utc=(
                    last_synced_at_utc.astimezone(UTC) if last_synced_at_utc is not None else None
                ),
                deleted_at_utc=resolved_del,
            )
        )

    def with_sync_state(
        self,
        *,
        synced_hash: str,
        synced_at_utc: datetime,
        operation: GemOperation = GemOperation.UPDATE,
        trace_id: str | None = None,
        external_version: str | None = None,
        event_at_utc: datetime | None = None,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        if self.lifecycle_state is GemLifecycleState.DELETED:
            return Result.fail(
                ConflictError(
                    code="GEM_TOMBSTONED_RESURRECTION_BLOCKED",
                    message=(
                        f"GEM entry '{self.id}' ({self.connection_id}/{self.external_id}) is "
                        "tombstoned (DELETED) and cannot accept late sync updates."
                    ),
                    remediation_hint="Ignore delayed retries for tombstoned records.",
                )
            )
        digest = synced_hash.strip().lower()
        if not is_valid_sha256(digest):
            return Result.fail(
                ValidationError(
                    code="INVALID_SYNC_HASH",
                    message="synced_hash must be a 64-character lowercase hex SHA-256 digest.",
                    remediation_hint="Pass a valid SHA-256 hex digest.",
                )
            )
        ts_res = _validate_monotonic_utc(
            synced_at_utc, field_name="synced_at_utc", baseline=self.updated_at_utc
        )
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        if event_at_utc is not None:
            ev_err = require_aware_utc(event_at_utc, "event_at_utc")
            if ev_err is not None:
                return Result.fail(ev_err)
        utc_ts = ts_res.unwrap()
        return Result.ok(
            replace(
                self,
                last_operation=operation,
                sync_status=GemSyncStatus.SYNCED,
                last_synced_hash=digest,
                last_synced_at_utc=utc_ts,
                external_version=_clean_opt(external_version, max_len=128) or self.external_version,
                last_event_at_utc=(
                    event_at_utc.astimezone(UTC)
                    if event_at_utc is not None
                    else self.last_event_at_utc
                ),
                last_trace_id=_clean_opt(trace_id, max_len=128) or self.last_trace_id,
                last_error_code=None,
                last_error_summary=None,
                updated_at_utc=utc_ts,
            )
        )

    def with_sync_failure(
        self,
        *,
        error_code: str,
        error_summary: str,
        failed_at_utc: datetime,
        trace_id: str | None = None,
        sync_status: GemSyncStatus = GemSyncStatus.FAILED,
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        ts_res = _validate_monotonic_utc(
            failed_at_utc, field_name="failed_at_utc", baseline=self.updated_at_utc
        )
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        utc_ts = ts_res.unwrap()
        return Result.ok(
            replace(
                self,
                sync_status=sync_status,
                last_error_code=_clean_opt(error_code, max_len=64) or "SYNC_FAILED",
                last_error_summary=_clean_opt(error_summary, max_len=512),
                last_trace_id=_clean_opt(trace_id, max_len=128) or self.last_trace_id,
                updated_at_utc=utc_ts,
            )
        )

    def with_tombstone(
        self, *, deleted_at_utc: datetime, trace_id: str | None = None
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        ts_res = _validate_monotonic_utc(
            deleted_at_utc, field_name="deleted_at_utc", baseline=self.updated_at_utc
        )
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        utc_del = ts_res.unwrap()
        return Result.ok(
            replace(
                self,
                lifecycle_state=GemLifecycleState.DELETED,
                last_operation=GemOperation.DELETE,
                sync_status=GemSyncStatus.SYNCED,
                deleted_at_utc=utc_del,
                last_trace_id=_clean_opt(trace_id, max_len=128) or self.last_trace_id,
                last_error_code=None,
                last_error_summary=None,
                updated_at_utc=utc_del,
            )
        )

    def with_reassigned_external_id(
        self, *, new_external_id: str, updated_at_utc: datetime
    ) -> Result[GlobalEntityMapEntry, DomainError]:
        cleaned = new_external_id.strip()
        if not cleaned:
            return Result.fail(
                ValidationError(
                    code="INVALID_GEM_MAPPING",
                    message="new_external_id must be non-empty.",
                    remediation_hint="Provide a non-blank replacement external identifier.",
                )
            )
        ts_res = _validate_monotonic_utc(
            updated_at_utc, field_name="updated_at_utc", baseline=self.updated_at_utc
        )
        if ts_res.is_err:
            return Result.fail(ts_res.unwrap_err())
        utc_upd = ts_res.unwrap()
        id_changed = cleaned != self.external_id
        return Result.ok(
            replace(
                self,
                external_id=cleaned,
                last_synced_hash=None if id_changed else self.last_synced_hash,
                last_synced_at_utc=None if id_changed else self.last_synced_at_utc,
                updated_at_utc=utc_upd,
            )
        )


__all__ = ["EntityMapIdPrefix", "GlobalEntityMapEntry"]
