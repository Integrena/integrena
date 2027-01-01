"""Dependency-injected Temporal activity checking Global Entity Map (GEM) parent links."""

from __future__ import annotations

from temporalio import activity

from energy.domain.models import EnergyEntity
from entity_map import GlobalEntityMapRepositoryPort
from temporal import ActivityQueueTarget, activity_tier, raise_temporal_non_retryable_error
from temporal.parent_wait import ParentLinkCheckRequestDto, ParentLinkCheckResultDto

ACTIVITY_CHECK_PARENT_GEM = "energy.check_parent_gem_link"


class GemCrosswalkActivities:
    """Single-responsibility activity adapter for Energy GEM parent-link lookups."""

    def __init__(self, *, gem_repo: GlobalEntityMapRepositoryPort) -> None:
        self._gem_repo = gem_repo

    @activity_tier(ActivityQueueTarget.DEFAULT)
    @activity.defn(name=ACTIVITY_CHECK_PARENT_GEM)
    async def check_parent_gem_link(
        self, req: ParentLinkCheckRequestDto
    ) -> ParentLinkCheckResultDto:
        """Check whether a required parent entity already exists in GEM for the target system."""
        try:
            parent_type = EnergyEntity(req.parent_entity_type.strip().upper())
        except ValueError:
            raise_temporal_non_retryable_error(
                code="INVALID_ENTITY_TYPE",
                message=f"Unsupported parent_entity_type '{req.parent_entity_type}'.",
            )
        entries = await self._gem_repo.list_by_group_for_connection(
            entity_type=parent_type,
            group_id=req.parent_canonical_id,
            connection_id=req.target_system,
        )
        entry = entries[0] if entries else None
        if entry is None:
            group_entries = await self._gem_repo.list_by_group(
                entity_type=parent_type,
                group_id=req.parent_canonical_id,
            )
            target_lower = req.target_system.strip().lower()
            entry = next((e for e in group_entries if e.external_system == target_lower), None)
        if entry is None:
            return ParentLinkCheckResultDto(is_linked=False, external_parent_id=None)
        return ParentLinkCheckResultDto(is_linked=True, external_parent_id=entry.external_id)


__all__ = ["ACTIVITY_CHECK_PARENT_GEM", "GemCrosswalkActivities"]
