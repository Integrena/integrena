"""Route-projected SHA-256 echo-loop hashing and deterministic 2-way conflict resolution."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType

from entity_map.domain.enums import ConflictPolicy
from seedwork import JsonDict, JsonValue, canonical_json_sha256


class ConflictResolutionDecision(StrEnum):
    """Outcome of evaluating a concurrent multi-app field edit against a ConflictPolicy."""

    APPLY_INCOMING = "APPLY_INCOMING"
    KEEP_EXISTING = "KEEP_EXISTING"
    FLAG_CONFLICT = "FLAG_CONFLICT"


@dataclass(frozen=True, slots=True)
class ConflictEvaluationResult:
    """Deterministic result of conflict evaluation across synced fields."""

    decision: ConflictResolutionDecision
    winning_fields: JsonDict
    conflicting_fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class _ConflictContext:
    incoming_fields: Mapping[str, JsonValue]
    existing_fields: Mapping[str, JsonValue]
    differing: tuple[str, ...]
    incoming_event_at_utc: datetime | None
    existing_event_at_utc: datetime | None
    incoming_is_primary: bool
    field_owners: Mapping[str, str]
    incoming_connection_id: str | None


type _ConflictEvaluator = Callable[[_ConflictContext], ConflictEvaluationResult]


def _normalize_scalar(value: JsonValue) -> JsonValue:
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, list):
        return [_normalize_scalar(item) for item in value]
    if isinstance(value, dict):
        return {str(k).strip(): _normalize_scalar(v) for k, v in sorted(value.items())}
    return value


def project_synced_fields(
    payload: Mapping[str, JsonValue],
    synced_fields: Sequence[str] | None = None,
) -> JsonDict:
    """Extract and normalize only the whitelisted fields for route-level echo comparison."""
    if not synced_fields:
        return {str(k).strip(): _normalize_scalar(v) for k, v in sorted(payload.items())}
    allowed = sorted({f.strip() for f in synced_fields if f.strip()})
    projected: JsonDict = {}
    for field_name in allowed:
        if field_name in payload:
            projected[field_name] = _normalize_scalar(payload[field_name])
    return projected


def compute_route_projected_hash(
    payload: Mapping[str, JsonValue],
    synced_fields: Sequence[str] | None = None,
) -> str:
    """Compute canonical SHA-256 over the normalized route-projected field subset."""
    projected = project_synced_fields(payload, synced_fields)
    return canonical_json_sha256(projected)


def _eval_manual_queue(ctx: _ConflictContext) -> ConflictEvaluationResult:
    return ConflictEvaluationResult(
        decision=ConflictResolutionDecision.FLAG_CONFLICT,
        winning_fields=dict(ctx.existing_fields),
        conflicting_fields=ctx.differing,
    )


def _eval_primary_wins(ctx: _ConflictContext) -> ConflictEvaluationResult:
    if ctx.incoming_is_primary:
        return ConflictEvaluationResult(
            decision=ConflictResolutionDecision.APPLY_INCOMING,
            winning_fields=dict(ctx.incoming_fields),
        )
    return ConflictEvaluationResult(
        decision=ConflictResolutionDecision.KEEP_EXISTING,
        winning_fields=dict(ctx.existing_fields),
        conflicting_fields=ctx.differing,
    )


def _eval_field_ownership(ctx: _ConflictContext) -> ConflictEvaluationResult:
    merged: JsonDict = dict(ctx.existing_fields)
    applied_any = False
    rejected: list[str] = []
    for key, inc_val in ctx.incoming_fields.items():
        owner = ctx.field_owners.get(key)
        is_allowed = (
            owner == ctx.incoming_connection_id
            or (owner is None and (ctx.incoming_is_primary or key not in ctx.existing_fields))
            or (owner is None and key not in ctx.differing)
        )
        if is_allowed:
            merged[key] = inc_val
            applied_any = True
        elif key in ctx.differing:
            rejected.append(key)
    decision = (
        ConflictResolutionDecision.APPLY_INCOMING
        if applied_any
        else ConflictResolutionDecision.KEEP_EXISTING
    )
    return ConflictEvaluationResult(
        decision=decision,
        winning_fields=merged,
        conflicting_fields=tuple(sorted(rejected)),
    )


def _eval_last_write_wins(ctx: _ConflictContext) -> ConflictEvaluationResult:
    if (
        ctx.incoming_event_at_utc is not None
        and ctx.existing_event_at_utc is not None
        and ctx.incoming_event_at_utc < ctx.existing_event_at_utc
    ):
        return ConflictEvaluationResult(
            decision=ConflictResolutionDecision.KEEP_EXISTING,
            winning_fields=dict(ctx.existing_fields),
            conflicting_fields=ctx.differing,
        )
    return ConflictEvaluationResult(
        decision=ConflictResolutionDecision.APPLY_INCOMING,
        winning_fields=dict(ctx.incoming_fields),
    )


_CONFLICT_EVALUATORS: Mapping[ConflictPolicy, _ConflictEvaluator] = MappingProxyType(
    {
        ConflictPolicy.MANUAL_CONFLICT_QUEUE: _eval_manual_queue,
        ConflictPolicy.PRIMARY_WINS: _eval_primary_wins,
        ConflictPolicy.FIELD_OWNERSHIP: _eval_field_ownership,
        ConflictPolicy.LAST_WRITE_WINS: _eval_last_write_wins,
    }
)


def evaluate_sync_conflict(
    *,
    policy: ConflictPolicy,
    incoming_fields: Mapping[str, JsonValue],
    existing_fields: Mapping[str, JsonValue],
    incoming_event_at_utc: datetime | None,
    existing_event_at_utc: datetime | None,
    incoming_is_primary: bool,
    field_owners: Mapping[str, str] | None = None,
    incoming_connection_id: str | None = None,
) -> ConflictEvaluationResult:
    """Evaluate how differing synced fields between two apps resolve under ``policy``."""
    differing = tuple(
        sorted(
            key
            for key, inc_val in incoming_fields.items()
            if key in existing_fields
            and _normalize_scalar(existing_fields[key]) != _normalize_scalar(inc_val)
        )
    )
    if not differing:
        return ConflictEvaluationResult(
            decision=ConflictResolutionDecision.APPLY_INCOMING,
            winning_fields=dict(incoming_fields),
        )
    evaluator = _CONFLICT_EVALUATORS[policy]
    return evaluator(
        _ConflictContext(
            incoming_fields=incoming_fields,
            existing_fields=existing_fields,
            differing=differing,
            incoming_event_at_utc=incoming_event_at_utc,
            existing_event_at_utc=existing_event_at_utc,
            incoming_is_primary=incoming_is_primary,
            field_owners=field_owners or {},
            incoming_connection_id=incoming_connection_id,
        )
    )


__all__ = [
    "ConflictEvaluationResult",
    "ConflictResolutionDecision",
    "compute_route_projected_hash",
    "evaluate_sync_conflict",
    "project_synced_fields",
]
