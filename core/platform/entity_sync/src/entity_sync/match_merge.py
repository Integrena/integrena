"""Generic dirty-data Match & Merge service reconciling UNMATCHED GEM rows for any entity."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import structlog

from entity_map import (
    GemLifecycleState,
    GemMatchStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from entity_sync._enums import EntitySyncErrorCode
from entity_sync.ports import SyncableEntityRegistry
from seedwork import DomainError, Result, ValidationError, utc_now

logger = structlog.get_logger(__name__)


@dataclass(frozen=True)
class GroupMergeReceipt:
    """Audit summary returned after idempotently merging a duplicate group into a canonical group."""

    entity_type: str
    canonical_group_id: str
    duplicate_group_id: str
    gem_rows_moved: int
    entity_rows_moved: int


@dataclass(frozen=True)
class UnmatchedReconciliationSummary:
    """Summary of automatic deterministic natural-key reconciliation across UNMATCHED rows."""

    entity_type: str
    scanned_count: int
    merged_count: int
    still_unmatched_count: int


class EntityMatchMergeService:
    """Reconciles dirty legacy UNMATCHED entities and performs idempotent two-phase group merges."""

    def __init__(
        self,
        *,
        gem_repo: GlobalEntityMapRepositoryPort,
        registry: SyncableEntityRegistry,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._gem = gem_repo
        self._registry = registry
        self._clock = clock

    async def merge_groups(
        self,
        *,
        entity_type: str,
        canonical_group_id: str,
        duplicate_group_id: str,
        trace_id: str | None = None,
    ) -> Result[GroupMergeReceipt, DomainError]:
        clean_type = entity_type.strip().upper()
        adapter = self._registry.get(clean_type)
        if adapter is None:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.UNSUPPORTED_ENTITY_TYPE.value,
                    message=f"Entity type '{clean_type}' is not registered for group merge.",
                    remediation_hint="Provide a supported entity_type registered in the platform.",
                )
            )
        clean_canon = canonical_group_id.strip()
        clean_dup = duplicate_group_id.strip()
        if not clean_canon or not clean_dup or clean_canon == clean_dup:
            return Result.fail(
                ValidationError(
                    code=EntitySyncErrorCode.INVALID_GROUP_MERGE.value,
                    message="canonical_group_id and duplicate_group_id must be distinct non-empty IDs.",
                    remediation_hint="Select two distinct entity groups to merge.",
                )
            )
        now_utc = self._clock().astimezone(UTC)
        gem_res = await self._gem.merge_groups(
            entity_type=clean_type,
            source_group_id=clean_dup,
            target_group_id=clean_canon,
            merged_at_utc=now_utc,
            trace_id=trace_id,
        )
        if gem_res.is_err:
            return Result.fail(gem_res.unwrap_err())
        moved_res = await adapter.reassign_group(
            from_group_id=clean_dup,
            to_group_id=clean_canon,
            now_utc=now_utc,
        )
        if moved_res.is_err:
            err = moved_res.unwrap_err()
            logger.error(
                "entity_sync_merge_partial_failure",
                entity_type=clean_type,
                canonical_group_id=clean_canon,
                duplicate_group_id=clean_dup,
                gem_rows_moved=gem_res.unwrap(),
                error_code=err.code,
                trace_id=trace_id,
            )
            return Result.fail(err)
        return Result.ok(
            GroupMergeReceipt(
                entity_type=clean_type,
                canonical_group_id=clean_canon,
                duplicate_group_id=clean_dup,
                gem_rows_moved=gem_res.unwrap(),
                entity_rows_moved=moved_res.unwrap(),
            )
        )

    async def reconcile_unmatched_by_natural_keys(
        self, *, entity_type: str, natural_keys: list[str]
    ) -> Result[UnmatchedReconciliationSummary, DomainError]:
        """Deterministically link UNMATCHED GEM rows sharing an exact natural key."""
        clean_type = entity_type.strip().upper()
        scanned = 0
        merged = 0
        still_unmatched = 0
        for raw_key in dict.fromkeys(k.strip() for k in natural_keys if k.strip()):
            candidates: list[GlobalEntityMapEntry] = list(
                await self._gem.find_by_natural_key(entity_type=clean_type, natural_key=raw_key)
            )
            active = [c for c in candidates if c.lifecycle_state is GemLifecycleState.ACTIVE]
            unmatched = [c for c in active if c.match_status is GemMatchStatus.UNMATCHED]
            scanned += len(unmatched)
            anchor = next(
                (c for c in active if c.is_origin or c.match_status is GemMatchStatus.MATCHED),
                None,
            )
            if anchor is None:
                still_unmatched += len(unmatched)
                continue
            for orphan in unmatched:
                if orphan.group_id == anchor.group_id:
                    continue
                merge_res = await self.merge_groups(
                    entity_type=clean_type,
                    canonical_group_id=anchor.group_id,
                    duplicate_group_id=orphan.group_id,
                )
                if merge_res.is_err:
                    return Result.fail(merge_res.unwrap_err())
                merged += 1
        return Result.ok(
            UnmatchedReconciliationSummary(
                entity_type=clean_type,
                scanned_count=scanned,
                merged_count=merged,
                still_unmatched_count=still_unmatched,
            )
        )


__all__ = [
    "EntityMatchMergeService",
    "GroupMergeReceipt",
    "UnmatchedReconciliationSummary",
]
