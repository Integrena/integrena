"""Co-located CQRS command, policy enums, and result contracts for Quarantine reprocessing."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum

import pyarrow as pa

from energy.domain.models import (
    BatchManifest,
    MeterAssetVeeSnapshot,
    QuarantineReasonCode,
)
from energy.domain.vee.engine_rules.policy import (
    OutageClusteringPolicy,
    PreVeeResult,
    VeePolicy,
)
from energy.domain.vee.ports.sinks import MeterAssetSnapshotPort
from energy.domain.vee.ports.storage import BatchIngestContext, SilverCommitReceipt


class ReprocessMode(StrEnum):
    """Explicit execution mode for Quarantine reprocessing (replaces boolean control coupling)."""

    DRY_RUN = "DRY_RUN"
    COMMIT = "COMMIT"


class SchemaErrorPolicy(StrEnum):
    """Explicit policy governing whether prior MALFORMED_RECORD_SCHEMA errors stay sticky."""

    PRESERVE_SCHEMA_ERRORS = "PRESERVE_SCHEMA_ERRORS"
    RECHECK_SCHEMA_ERRORS = "RECHECK_SCHEMA_ERRORS"


@dataclass(frozen=True)
class ReprocessQuarantineCommand:
    """Co-located CQRS command to preview or surgically reprocess a Quarantine Parquet snapshot."""

    quarantine_uri: str
    context: BatchIngestContext
    meter_assets: MeterAssetSnapshotPort | Sequence[MeterAssetVeeSnapshot] | pa.Table
    mode: ReprocessMode = ReprocessMode.DRY_RUN
    schema_error_policy: SchemaErrorPolicy = SchemaErrorPolicy.PRESERVE_SCHEMA_ERRORS
    meter_serials: frozenset[str] | None = None
    reason_codes: frozenset[QuarantineReasonCode] | None = None
    vee_policy: VeePolicy | None = None
    outage_clustering_policy: OutageClusteringPolicy | None = None
    reprocess_batch_id: str | None = None


@dataclass(frozen=True)
class ReprocessDryRunDiff:
    """Deterministic before/after reconciliation diff produced for preview and committed reprocess."""

    total_quarantined_evaluated: int
    would_promote_to_silver: int
    would_remain_quarantined: int
    would_drop_as_duplicate: int
    before_reason_counts: dict[str, int]
    after_reason_counts: dict[str, int]


@dataclass(frozen=True)
class ReprocessQuarantineResult:
    """Co-located CQRS result for Quarantine preview or committed surgical promotion."""

    reprocess_batch_id: str
    mode: ReprocessMode
    diff: ReprocessDryRunDiff
    pre_vee: PreVeeResult
    silver_receipt: SilverCommitReceipt | None = None
    remaining_quarantine_uri: str | None = None
    manifest: BatchManifest | None = None
    was_idempotent_replay: bool = False


def build_reprocess_diff(
    pre_vee: PreVeeResult,
    *,
    before_reasons: dict[str, int],
    after_reasons: dict[str, int],
) -> ReprocessDryRunDiff:
    """Build deterministic before/after reconciliation diff from a Pre-VEE evaluation."""
    return ReprocessDryRunDiff(
        total_quarantined_evaluated=pre_vee.counts.raw_row_count,
        would_promote_to_silver=pre_vee.counts.valid_row_count,
        would_remain_quarantined=pre_vee.counts.quarantined_row_count,
        would_drop_as_duplicate=pre_vee.counts.duplicate_row_count,
        before_reason_counts=before_reasons,
        after_reason_counts=after_reasons,
    )
