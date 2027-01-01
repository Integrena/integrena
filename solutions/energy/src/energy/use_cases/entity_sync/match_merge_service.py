"""Dirty-data Match & Merge service reconciling UNMATCHED GEM rows and duplicate groups."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime

from energy.domain.models import ConsumerRepositoryPort, EnergyEntity
from energy.use_cases.entity_sync._enums import EntitySyncErrorCode
from entity_map import (
    GemLifecycleState,
    GemMatchStatus,
    GlobalEntityMapEntry,
    GlobalEntityMapRepositoryPort,
)
from seedwork import DomainError, Result, ValidationError, utc_now

_CONSUMER_ENTITY_TYPE = EnergyEntity.CONSUMER.value


@dataclass(frozen=True)
class GroupMergeReceipt:
    """Audit summary returned after atomically merging a duplicate group into a canonical group."""

    canonical_group_id: str
    duplicate_group_id: str
    gem_rows_moved: int
    consumer_rows_moved: int


@dataclass(frozen=True)
class UnmatchedReconciliationSummary:
    """Summary of automatic deterministic business-key reconciliation across UNMATCHED rows."""

    scanned_count: int
    merged_count: int
    still_unmatched_count: int


class EntityMatchMergeService:
    """Reconciles dirty legacy UNMATCHED entities and performs atomic cross-table group merges."""

    def __init__(
        self,
        *,
        gem_repo: GlobalEntityMapRepositoryPort,
        consumer_repo: ConsumerRepositoryPort,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._gem = gem_repo
        self._consumers = consumer_repo
        self._clock = clock

    async def merge_groups(
        self,
        *,
        canonical_group_id: str,
        duplicate_group_id: str,
        trace_id: str | None = None,
    ) -> Result[GroupMergeReceipt, DomainError]:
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
        dup_consumers = await self._consumers.list_by_group(clean_dup)
        gem_res = await self._gem.merge_groups(
            entity_type=_CONSUMER_ENTITY_TYPE,
            source_group_id=clean_dup,
            target_group_id=clean_canon,
            merged_at_utc=now_utc,
            trace_id=trace_id,
        )
        if gem_res.is_err:
            return Result.fail(gem_res.unwrap_err())
        moved_consumers = 0
        for consumer in dup_consumers:
            reassigned = replace(
                consumer,
                group_id=clean_canon,
                is_primary=False,
                updated_at_utc=now_utc,
            )
            save_res = await self._consumers.upsert(reassigned)
            if save_res.is_err:
                return Result.fail(save_res.unwrap_err())
            moved_consumers += 1
        return Result.ok(
            GroupMergeReceipt(
                canonical_group_id=clean_canon,
                duplicate_group_id=clean_dup,
                gem_rows_moved=gem_res.unwrap(),
                consumer_rows_moved=moved_consumers,
            )
        )

    async def reconcile_unmatched_by_natural_keys(
        self, *, natural_keys: list[str]
    ) -> Result[UnmatchedReconciliationSummary, DomainError]:
        """Deterministically link UNMATCHED Consumer GEM rows sharing an exact CA Number."""
        scanned = 0
        merged = 0
        still_unmatched = 0
        for raw_key in dict.fromkeys(k.strip() for k in natural_keys if k.strip()):
            candidates: list[GlobalEntityMapEntry] = list(
                await self._gem.find_by_natural_key(
                    entity_type=_CONSUMER_ENTITY_TYPE,
                    natural_key=raw_key,
                )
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
                    canonical_group_id=anchor.group_id,
                    duplicate_group_id=orphan.group_id,
                )
                if merge_res.is_err:
                    return Result.fail(merge_res.unwrap_err())
                merged += 1
        return Result.ok(
            UnmatchedReconciliationSummary(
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
