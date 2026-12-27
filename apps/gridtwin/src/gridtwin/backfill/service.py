"""BackfillService orchestrating streaming Fast-Forward Historical Backfill jobs with bounded history."""

from __future__ import annotations

import asyncio
import threading
import time
from collections import OrderedDict
from datetime import UTC, timedelta

from gridtwin.backfill.engine import iter_backfill_csv_chunks, select_backfill_meters
from gridtwin.backfill.writers import (
    BackfillChunkWriter,
    BronzeDropBackfillWriter,
    InProcessEnergyNormalizerBridge,
)
from gridtwin.domain.ports import FileDropPort
from gridtwin.domain.scenario_contracts import (
    BackfillJobResult,
    BackfillJobStatus,
    BackfillMode,
    BackfillRequest,
)
from gridtwin.world import WorldRuntimeManager
from seedwork import DomainError, NotFoundError, Result, ValidationError

DEFAULT_BACKFILL_JOB_HISTORY = 100


class BackfillService:
    """Executes streaming historical backfill runs & tracks bounded job telemetry."""

    def __init__(
        self,
        *,
        world_manager: WorldRuntimeManager,
        file_drop: FileDropPort | None = None,
        max_jobs: int = DEFAULT_BACKFILL_JOB_HISTORY,
    ) -> None:
        if isinstance(max_jobs, bool) or max_jobs < 1:
            raise ValueError("max_jobs must be an integer >= 1")
        self._world_manager = world_manager
        self._file_drop: FileDropPort | None = file_drop
        self._max_jobs = max_jobs
        self._lock = threading.RLock()
        self._seq = 0
        self._jobs: OrderedDict[str, BackfillJobResult] = OrderedDict()

    @property
    def file_drop(self) -> FileDropPort | None:
        return self._file_drop

    def _next_job_id(self) -> str:
        with self._lock:
            self._seq += 1
            return f"gtn-bf-{self._seq:06d}"

    def _record_job(self, result: BackfillJobResult) -> BackfillJobResult:
        with self._lock:
            self._jobs[result.job_id] = result
            self._jobs.move_to_end(result.job_id)
            while len(self._jobs) > self._max_jobs:
                self._jobs.popitem(last=False)
            return result

    def get_job(self, job_id: str) -> Result[BackfillJobResult, DomainError]:
        cleaned = job_id.strip()
        with self._lock:
            job = self._jobs.get(cleaned)
            if job is None:
                return Result.fail(
                    NotFoundError(
                        code="BACKFILL_JOB_NOT_FOUND",
                        message=f"Unknown backfill job_id '{job_id}'.",
                        remediation_hint="Query GET /twin/backfill to inspect recent backfill jobs.",
                    )
                )
            return Result.ok(job)

    def list_jobs(self) -> tuple[BackfillJobResult, ...]:
        with self._lock:
            return tuple(self._jobs.values())

    def _resolve_writer(self, mode: BackfillMode) -> Result[BackfillChunkWriter, DomainError]:
        if mode is BackfillMode.IN_PROCESS_NORMALIZER:
            return Result.ok(InProcessEnergyNormalizerBridge())
        if self._file_drop is None:
            return Result.fail(
                ValidationError(
                    code="FILE_DROP_NOT_CONFIGURED",
                    message="BRONZE_DROP backfill requires a configured FileDropPort adapter.",
                    remediation_hint=(
                        "Inject a FileDropPort (LocalDirectoryFileDrop, ObstoreBronzeFileDrop, "
                        "or InMemoryFileDrop) or run with mode='IN_PROCESS_NORMALIZER'."
                    ),
                )
            )
        return Result.ok(BronzeDropBackfillWriter(self._file_drop))

    async def run(self, request: BackfillRequest) -> Result[BackfillJobResult, DomainError]:
        """Run a streaming historical backfill and record its Kirchhoff-consistent job summary."""
        world_res = self._world_manager.get(request.utility_id)
        if world_res.is_err:
            return Result.fail(world_res.unwrap_err())
        world = world_res.unwrap()
        meters = select_backfill_meters(world, max_meters=request.max_meters)
        if not meters:
            return Result.fail(
                ValidationError(
                    code="EMPTY_UTILITY_FLEET",
                    message=f"Utility namespace '{request.utility_id}' has zero meters.",
                    remediation_hint="Reset or seed the utility namespace before running backfill.",
                )
            )

        writer_res = self._resolve_writer(request.mode)
        if writer_res.is_err:
            return Result.fail(writer_res.unwrap_err())
        writer = writer_res.unwrap()

        job_id = self._next_job_id()
        now_utc = world.clock.now().astimezone(UTC)
        end_utc = (
            (request.start_utc + timedelta(days=request.days)).astimezone(UTC)
            if request.start_utc is not None
            else now_utc
        )
        start_utc = (
            request.start_utc.astimezone(UTC)
            if request.start_utc is not None
            else (end_utc - timedelta(days=request.days))
        )

        t0 = time.perf_counter()
        bronze_uris: list[str] = []
        intervals_generated = 0
        chunks_emitted = 0
        valid_rows = 0
        quarantined_rows = 0
        total_true = 0.0
        total_reported = 0.0
        total_theft = 0.0

        chunk_iter = iter_backfill_csv_chunks(
            world=world,
            request=request,
            meters=meters,
            start_utc=start_utc,
        )
        try:
            while True:
                chunk = await asyncio.to_thread(next, chunk_iter, None)
                if chunk is None:
                    break
                write_res = await writer.write_chunk(
                    utility_id=world.utility_id,
                    job_id=job_id,
                    chunk_index=chunk.chunk_index,
                    csv_bytes=chunk.csv_bytes,
                    meters=meters,
                    now_utc=now_utc,
                )
                if write_res.is_err:
                    err = write_res.unwrap_err()
                    failed = BackfillJobResult(
                        job_id=job_id,
                        utility_id=world.utility_id,
                        mode=request.mode,
                        status=BackfillJobStatus.FAILED,
                        days=request.days,
                        start_utc=start_utc,
                        end_utc=end_utc,
                        meter_count=len(meters),
                        intervals_generated=intervals_generated,
                        chunks_emitted=chunks_emitted,
                        bronze_uris=tuple(bronze_uris),
                        normalizer_valid_rows=valid_rows,
                        normalizer_quarantined_rows=quarantined_rows,
                        total_true_kwh=total_true,
                        total_reported_kwh=total_reported,
                        total_planted_theft_kwh=total_theft,
                        elapsed_ms=(time.perf_counter() - t0) * 1000.0,
                        error_message=f"{err.code}: {err.message}",
                    )
                    self._record_job(failed)
                    return Result.fail(err)

                metrics = write_res.unwrap()
                if metrics.bronze_uri is not None:
                    bronze_uris.append(metrics.bronze_uri)
                intervals_generated += chunk.row_count
                chunks_emitted += 1
                valid_rows += metrics.valid_rows
                quarantined_rows += metrics.quarantined_rows
                total_true += chunk.true_kwh_sum
                total_reported += chunk.reported_kwh_sum
                total_theft += chunk.planted_theft_kwh_sum
        finally:
            chunk_iter.close()

        completed = BackfillJobResult(
            job_id=job_id,
            utility_id=world.utility_id,
            mode=request.mode,
            status=BackfillJobStatus.COMPLETED,
            days=request.days,
            start_utc=start_utc,
            end_utc=end_utc,
            meter_count=len(meters),
            intervals_generated=intervals_generated,
            chunks_emitted=chunks_emitted,
            bronze_uris=tuple(bronze_uris),
            normalizer_valid_rows=valid_rows,
            normalizer_quarantined_rows=quarantined_rows,
            total_true_kwh=total_true,
            total_reported_kwh=total_reported,
            total_planted_theft_kwh=total_theft,
            elapsed_ms=(time.perf_counter() - t0) * 1000.0,
        )
        return Result.ok(self._record_job(completed))

    def reset(self) -> None:
        with self._lock:
            self._seq = 0
            self._jobs.clear()


__all__ = ["DEFAULT_BACKFILL_JOB_HISTORY", "BackfillService"]
