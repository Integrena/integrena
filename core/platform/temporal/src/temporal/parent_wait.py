"""Generic deterministic Temporal helpers for Signal-driven parent entity crosswalk waiting."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow

from temporal.contracts import WorkflowTaskQueue
from temporal.errors import build_activity_retry_policy

_MAX_BUFFERED_PARENT_SIGNALS = 64


@dataclass(frozen=True)
class ParentLinkCheckRequestDto:
    """Activity input verifying whether a parent entity already exists in entity_map."""

    parent_entity_type: str
    parent_canonical_id: str
    target_system: str


@dataclass(frozen=True)
class ParentLinkCheckResultDto:
    """Activity output indicating whether parent entity_map crosswalk is linked."""

    is_linked: bool
    external_parent_id: str | None = None


@dataclass(frozen=True)
class ParentLinkedSignal:
    """Signal waking a waiting child sync workflow once its parent entity links in entity_map."""

    parent_entity_type: str
    parent_canonical_id: str
    external_parent_id: str
    target_system: str


@dataclass(frozen=True)
class ErpSyncOutcomeDto:
    """Typed terminal outcome returned by parent-gated external entity sync workflows."""

    canonical_id: str
    target_system: str
    external_entity_id: str | None
    delivery_ledger_id: str | None
    skipped_unchanged: bool
    parent_wait_timed_out: bool = False


def _signal_dedup_key(signal: ParentLinkedSignal) -> tuple[str, str, str]:
    return (
        signal.parent_entity_type.strip().upper(),
        signal.parent_canonical_id.strip(),
        signal.target_system.strip().lower(),
    )


def buffer_parent_linked_signal(
    buffer: list[ParentLinkedSignal], signal: ParentLinkedSignal
) -> None:
    """Append an inbound ParentLinkedSignal with dedup and bounded FIFO eviction."""
    if not signal.external_parent_id.strip():
        return
    key = _signal_dedup_key(signal)
    for idx, existing in enumerate(buffer):
        if _signal_dedup_key(existing) == key:
            buffer.pop(idx)
            break
    if len(buffer) >= _MAX_BUFFERED_PARENT_SIGNALS:
        buffer.pop(0)
    buffer.append(signal)


def find_matching_parent_signal(
    buffer: Sequence[ParentLinkedSignal],
    *,
    parent_entity_type: str,
    required_parent_id: str,
    target_system: str,
) -> str | None:
    """Return external_parent_id ONLY when entity_type, canonical_id, and target_system match."""
    want_type = parent_entity_type.strip().upper()
    want_id = required_parent_id.strip()
    want_sys = target_system.strip().lower()
    for sig in buffer:
        if (
            sig.parent_entity_type.strip().upper() == want_type
            and sig.parent_canonical_id.strip() == want_id
            and sig.target_system.strip().lower() == want_sys
            and sig.external_parent_id.strip()
        ):
            return sig.external_parent_id.strip()
    return None


async def await_parent_entity_link(
    *,
    activity_name: str,
    parent_entity_type: str,
    required_parent_id: str | None,
    target_system: str,
    timeout_seconds: int,
    signal_buffer: Sequence[ParentLinkedSignal],
) -> tuple[bool, str | None]:
    """Ensure a parent entity is linked in entity_map before outbound sync.

    1. Checks already-buffered matching signals first (avoids wasted DB activity on SignalWithStart).
    2. Queries entity_map via ``activity_name``.
    3. Parks durably on ``workflow.wait_condition`` matching strictly on entity_type, canonical_id,
       and target_system.
    """
    if not required_parent_id or not required_parent_id.strip():
        return (True, None)

    clean_type = parent_entity_type.strip().upper()
    clean_id = required_parent_id.strip()
    clean_sys = target_system.strip().lower()

    early_match = find_matching_parent_signal(
        signal_buffer,
        parent_entity_type=clean_type,
        required_parent_id=clean_id,
        target_system=clean_sys,
    )
    if early_match is not None:
        return (True, early_match)

    check_res: ParentLinkCheckResultDto = await workflow.execute_activity(
        activity_name,
        ParentLinkCheckRequestDto(
            parent_entity_type=clean_type,
            parent_canonical_id=clean_id,
            target_system=clean_sys,
        ),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(seconds=30),
        retry_policy=build_activity_retry_policy(maximum_attempts=3),
        result_type=ParentLinkCheckResultDto,
    )
    if check_res.is_linked and check_res.external_parent_id:
        return (True, check_res.external_parent_id)

    try:
        await workflow.wait_condition(
            lambda: (
                find_matching_parent_signal(
                    signal_buffer,
                    parent_entity_type=clean_type,
                    required_parent_id=clean_id,
                    target_system=clean_sys,
                )
                is not None
            ),
            timeout=timedelta(seconds=max(1, timeout_seconds)),
        )
    except TimeoutError:
        return (False, None)
    return (
        True,
        find_matching_parent_signal(
            signal_buffer,
            parent_entity_type=clean_type,
            required_parent_id=clean_id,
            target_system=clean_sys,
        ),
    )


async def await_and_sync_parent_gated_entity(
    *,
    check_activity_name: str,
    sync_activity_name: str,
    parent_entity_type: str,
    canonical_id: str,
    target_system: str,
    required_parent_id: str | None,
    parent_wait_timeout_seconds: int,
    signal_buffer: Sequence[ParentLinkedSignal],
    build_request: Callable[[str | None], object],
) -> ErpSyncOutcomeDto:
    """Wait for parent entity_map linkage, then execute the sync activity with heartbeat."""
    parent_ready, external_parent_id = await await_parent_entity_link(
        activity_name=check_activity_name,
        parent_entity_type=parent_entity_type,
        required_parent_id=required_parent_id,
        target_system=target_system,
        timeout_seconds=parent_wait_timeout_seconds,
        signal_buffer=signal_buffer,
    )
    if not parent_ready:
        return ErpSyncOutcomeDto(
            canonical_id=canonical_id,
            target_system=target_system,
            external_entity_id=None,
            delivery_ledger_id=None,
            skipped_unchanged=False,
            parent_wait_timed_out=True,
        )

    outcome: ErpSyncOutcomeDto = await workflow.execute_activity(
        sync_activity_name,
        build_request(external_parent_id),
        task_queue=WorkflowTaskQueue.DEFAULT.value,
        start_to_close_timeout=timedelta(minutes=2),
        heartbeat_timeout=timedelta(seconds=30),
        retry_policy=build_activity_retry_policy(
            initial_interval_seconds=2.0,
            maximum_interval_seconds=120.0,
            maximum_attempts=5,
        ),
        result_type=ErpSyncOutcomeDto,
    )
    return outcome


__all__ = [
    "ErpSyncOutcomeDto",
    "ParentLinkCheckRequestDto",
    "ParentLinkCheckResultDto",
    "ParentLinkedSignal",
    "await_and_sync_parent_gated_entity",
    "await_parent_entity_link",
    "buffer_parent_linked_signal",
    "find_matching_parent_signal",
]
