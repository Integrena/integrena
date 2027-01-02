"""Unit tests for Temporal ReplayKind.RAW_EVENT_REPLAY activity execution."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import cast

import pytest

from audit import RawEventAudit, RawEventAuditRepositoryPort, RawEventStatus
from energy.domain.models import EnergyEntity
from energy.mappers.ingestors import (
    EntityRecordIngestorPort,
    EntityRecordIngestorRegistry,
    IngestedRecordRef,
)
from energy.use_cases.replay.activities import ReplayActivities
from energy.use_cases.replay.contracts import ReplayWorkflowInput
from seedwork import DomainError, JsonDict, ReplayKind, Result

from ..workflows._fakes import (
    InMemoryExtractionJobRepo,
    InMemoryObjectStorage,
)

_NOW = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)


class _RawEventRepo:
    def __init__(self, events: tuple[RawEventAudit, ...]) -> None:
        self.events = {e.id: e for e in events}

    async def get_by_id(self, event_id: str) -> RawEventAudit | None:
        return self.events.get(event_id)

    async def save(self, event: RawEventAudit) -> Result[RawEventAudit, DomainError]:
        self.events[event.id] = event
        return Result.ok(event)


class _PremiseIngestor:
    def __init__(self) -> None:
        self.seen: list[JsonDict] = []

    @property
    def entity_type(self) -> EnergyEntity:
        return EnergyEntity.PREMISE

    async def ingest_record(
        self,
        *,
        record: JsonDict,
        correlation_id: str,
        now_utc: datetime,
        source_connection_id: str | None = None,
        source_event_id: str | None = None,
    ) -> Result[IngestedRecordRef, DomainError]:
        _ = (correlation_id, now_utc, source_connection_id, source_event_id)
        self.seen.append(record)
        return Result.ok(
            IngestedRecordRef(
                entity_key=EnergyEntity.PREMISE.explorer_key,
                record_id="ig_prm_1",
                display_key=str(record.get("premise_code", "P-1")),
            )
        )


@pytest.mark.unit
async def test_raw_event_replay_activity_reprocesses_quarantined_event_with_override() -> None:
    raw_event = RawEventAudit(
        id="ig_evt_sync_1",
        source_system="sap_cis",
        event_type=EnergyEntity.PREMISE.value,
        trace_id="ig_trc_orig_1",
        correlation_id="corr-sync-1",
        payload_sha256="b" * 64,
        payload_bytes=40,
        request_payload_json={"premise_code": "BAD"},
        status=RawEventStatus.QUARANTINED,
        received_at_utc=_NOW,
    )
    repo = _RawEventRepo((raw_event,))
    ingestor = _PremiseIngestor()
    acts = ReplayActivities(
        extraction_job_repo=InMemoryExtractionJobRepo(),
        object_storage=InMemoryObjectStorage(),
        raw_event_repo=cast(RawEventAuditRepositoryPort, repo),
        ingestor_registry=EntityRecordIngestorRegistry((cast(EntityRecordIngestorPort, ingestor),)),
        clock=lambda: _NOW,
    )

    out = await acts.execute_replay(
        ReplayWorkflowInput(
            replay_kind=ReplayKind.RAW_EVENT_REPLAY.value,
            target_id="ig_evt_sync_1",
            correlation_id="corr-sync-1",
            actor_subject="ops_admin",
            reason="Fixed premise code",
            trace_id="ig_trc_child_1",
            payload_override={"premise_code": "PRM-FIXED"},
        )
    )
    assert out.status == "COMPLETED"
    assert out.promoted_row_count == 1
    assert ingestor.seen == [{"premise_code": "PRM-FIXED"}]
    assert repo.events["ig_evt_sync_1"].status is RawEventStatus.NORMALIZED
