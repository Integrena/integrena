"""Thread-safe SCD Type-2 topology store & electrical parent-child traversal graph."""

from __future__ import annotations

import threading
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime

from gridtwin.domain.topology import (
    FeederBreakerState,
    FeederState,
    Scd2TopologyEdge,
    SubstationState,
    TransformerState,
    TransformerStatus,
)
from gridtwin.world.state_codec import deserialize_topology_state, serialize_topology_state
from seedwork import DomainError, JsonDict, NotFoundError, Result, ValidationError


class Scd2TopologyStore:
    """Maintains live Substation -> Feeder -> Transformer -> ServicePoint state & SCD2 history."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._substations: dict[str, SubstationState] = {}
        self._feeders: dict[str, FeederState] = {}
        self._transformers: dict[str, TransformerState] = {}
        self._edges_by_sp: dict[str, list[Scd2TopologyEdge]] = {}

    def seed_from_records(
        self,
        topology_records: Sequence[JsonDict],
        *,
        base_time_utc: datetime,
    ) -> None:
        """Initialize substations, feeders, transformers, and open-ended SCD2 edges from seed rows."""
        base_ts = base_time_utc.astimezone(UTC)
        with self._lock:
            self._substations.clear()
            self._feeders.clear()
            self._transformers.clear()
            self._edges_by_sp.clear()

            sp_counts_by_tx: dict[str, int] = {}
            for rec in topology_records:
                tx_id = str(rec.get("transformer_id") or "")
                if tx_id:
                    sp_counts_by_tx[tx_id] = sp_counts_by_tx.get(tx_id, 0) + 1

            for rec in topology_records:
                sp_code = str(rec["service_point_code"])
                sub_id = str(rec["substation_id"])
                fdr_id = str(rec["feeder_id"])
                tx_id = str(rec["transformer_id"])
                phase = str(rec.get("phase_configuration") or "A")

                if sub_id not in self._substations:
                    self._substations[sub_id] = SubstationState(substation_id=sub_id)
                if fdr_id not in self._feeders:
                    self._feeders[fdr_id] = FeederState(
                        feeder_id=fdr_id,
                        substation_id=sub_id,
                        weather_zone=f"ZONE-{sub_id}",
                    )
                if tx_id not in self._transformers:
                    downstream_count = sp_counts_by_tx.get(tx_id, 1)
                    rated_kva = float(max(50, downstream_count * 15))
                    self._transformers[tx_id] = TransformerState(
                        transformer_id=tx_id,
                        feeder_id=fdr_id,
                        substation_id=sub_id,
                        rated_kva=rated_kva,
                    )
                self._edges_by_sp[sp_code] = [
                    Scd2TopologyEdge(
                        service_point_code=sp_code,
                        substation_id=sub_id,
                        feeder_id=fdr_id,
                        transformer_id=tx_id,
                        phase_configuration=phase,
                        valid_from_utc=base_ts,
                        valid_to_utc=None,
                    )
                ]

    def list_substations(self) -> tuple[SubstationState, ...]:
        with self._lock:
            return tuple(self._substations[k] for k in sorted(self._substations))

    def list_feeders(self) -> tuple[FeederState, ...]:
        with self._lock:
            return tuple(self._feeders[k] for k in sorted(self._feeders))

    def list_transformers(self) -> tuple[TransformerState, ...]:
        with self._lock:
            return tuple(self._transformers[k] for k in sorted(self._transformers))

    def get_feeder(self, feeder_id: str) -> FeederState | None:
        with self._lock:
            return self._feeders.get(feeder_id)

    def get_transformer(self, transformer_id: str) -> TransformerState | None:
        with self._lock:
            return self._transformers.get(transformer_id)

    def current_edge(self, service_point_code: str) -> Scd2TopologyEdge | None:
        with self._lock:
            history = self._edges_by_sp.get(service_point_code)
            return history[-1] if history else None

    def edge_at(
        self,
        service_point_code: str,
        timestamp_utc: datetime,
    ) -> Scd2TopologyEdge | None:
        """Return the SCD Type-2 edge active at ``timestamp_utc`` (point-in-time attribution)."""
        ts = timestamp_utc.astimezone(UTC)
        with self._lock:
            for edge in self._edges_by_sp.get(service_point_code, ()):
                if edge.is_active_at(ts):
                    return edge
            return None

    def edge_history(self, service_point_code: str) -> tuple[Scd2TopologyEdge, ...]:
        with self._lock:
            return tuple(self._edges_by_sp.get(service_point_code, ()))

    def retie_service_point(
        self,
        service_point_code: str,
        *,
        substation_id: str,
        feeder_id: str,
        transformer_id: str,
        phase_configuration: str,
        effective_at_utc: datetime,
    ) -> Result[Scd2TopologyEdge, DomainError]:
        """Close the active SCD2 edge and open a new parent binding at ``effective_at_utc``."""
        if effective_at_utc.tzinfo is None or effective_at_utc.utcoffset() is None:
            return Result.fail(
                ValidationError(
                    code="INVALID_EFFECTIVE_TIMESTAMP",
                    message="effective_at_utc must be timezone-aware UTC.",
                    remediation_hint="Provide a timezone-aware UTC datetime.",
                )
            )
        eff_ts = effective_at_utc.astimezone(UTC)
        with self._lock:
            history = self._edges_by_sp.get(service_point_code)
            if history is None:
                return Result.fail(
                    NotFoundError(
                        code="SERVICE_POINT_NOT_FOUND",
                        message=f"Unknown service_point_code '{service_point_code}'.",
                        remediation_hint="Verify the service_point_code exists in GridTopology.",
                    )
                )
            current = history[-1]
            if eff_ts <= current.valid_from_utc:
                return Result.fail(
                    ValidationError(
                        code="SCD2_NON_MONOTONIC_EFFECTIVE_TIME",
                        message=(
                            f"effective_at_utc ({eff_ts.isoformat()}) must be strictly after "
                            f"current valid_from_utc ({current.valid_from_utc.isoformat()})."
                        ),
                        remediation_hint="Advance simulation time before applying another feeder re-tie.",
                    )
                )

            if substation_id not in self._substations:
                self._substations[substation_id] = SubstationState(substation_id=substation_id)
            if feeder_id not in self._feeders:
                self._feeders[feeder_id] = FeederState(
                    feeder_id=feeder_id,
                    substation_id=substation_id,
                    weather_zone=f"ZONE-{substation_id}",
                )
            if transformer_id not in self._transformers:
                self._transformers[transformer_id] = TransformerState(
                    transformer_id=transformer_id,
                    feeder_id=feeder_id,
                    substation_id=substation_id,
                )

            history[-1] = current.close_at(eff_ts)
            new_edge = Scd2TopologyEdge(
                service_point_code=service_point_code,
                substation_id=substation_id,
                feeder_id=feeder_id,
                transformer_id=transformer_id,
                phase_configuration=phase_configuration,
                valid_from_utc=eff_ts,
                valid_to_utc=None,
            )
            history.append(new_edge)
            return Result.ok(new_edge)

    def set_feeder_breaker(
        self,
        feeder_id: str,
        breaker_state: FeederBreakerState,
    ) -> Result[FeederState, DomainError]:
        with self._lock:
            feeder = self._feeders.get(feeder_id)
            if feeder is None:
                return Result.fail(
                    NotFoundError(
                        code="FEEDER_NOT_FOUND",
                        message=f"Unknown feeder_id '{feeder_id}'.",
                        remediation_hint="Query GET /twin/topology to inspect valid feeder IDs.",
                    )
                )
            updated = replace(feeder, breaker_state=breaker_state)
            self._feeders[feeder_id] = updated
            return Result.ok(updated)

    def set_transformer_status(
        self,
        transformer_id: str,
        status: TransformerStatus,
    ) -> Result[TransformerState, DomainError]:
        with self._lock:
            tx = self._transformers.get(transformer_id)
            if tx is None:
                return Result.fail(
                    NotFoundError(
                        code="TRANSFORMER_NOT_FOUND",
                        message=f"Unknown transformer_id '{transformer_id}'.",
                        remediation_hint="Query GET /twin/topology to inspect valid transformer IDs.",
                    )
                )
            updated = replace(tx, status=status)
            self._transformers[transformer_id] = updated
            return Result.ok(updated)

    def service_points_under_transformer(self, transformer_id: str) -> tuple[str, ...]:
        with self._lock:
            return tuple(
                sp
                for sp, history in self._edges_by_sp.items()
                if history and history[-1].transformer_id == transformer_id
            )

    def service_points_under_feeder(self, feeder_id: str) -> tuple[str, ...]:
        with self._lock:
            return tuple(
                sp
                for sp, history in self._edges_by_sp.items()
                if history and history[-1].feeder_id == feeder_id
            )

    def is_service_point_energized(self, service_point_code: str) -> tuple[bool, bool]:
        """Return ``(feeder_energized, transformer_energized)`` for a service point."""
        with self._lock:
            edge = self.current_edge(service_point_code)
            if edge is None:
                return (True, True)
            feeder = self._feeders.get(edge.feeder_id)
            tx = self._transformers.get(edge.transformer_id)
            return (
                feeder.is_energized if feeder is not None else True,
                tx.is_energized if tx is not None else True,
            )

    def export_state(self) -> JsonDict:
        """Serialize live feeder/transformer state and SCD2 history for atomic checkpointing."""
        with self._lock:
            return serialize_topology_state(
                substations=self._substations,
                feeders=self._feeders,
                transformers=self._transformers,
                edges_by_sp=self._edges_by_sp,
            )

    def restore_state(self, payload: JsonDict) -> None:
        """Restore live feeder/transformer state and SCD2 history from a checkpoint snapshot."""
        subs, feeders, txs, edges = deserialize_topology_state(payload)
        with self._lock:
            if subs:
                self._substations = subs
            if feeders:
                self._feeders = feeders
            if txs:
                self._transformers = txs
            if edges:
                self._edges_by_sp = edges


__all__ = ["Scd2TopologyStore"]
