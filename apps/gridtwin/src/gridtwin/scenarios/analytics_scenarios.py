"""Pillar 2 (Nova Analytics) built-in scenarios: SCD2 re-tie, late VEE wave, theft ring & storm SAIDI."""

from __future__ import annotations

from datetime import timedelta
from types import MappingProxyType

from gridtwin.domain.assets import CommsState
from gridtwin.domain.scenario_contracts import (
    ScenarioCategory,
    ScenarioDescriptor,
    ScenarioId,
    VerificationRecord,
)
from gridtwin.scenarios.context import (
    ScenarioExecutionContext,
    ScenarioHandler,
    parse_float_param,
    parse_int_param,
)
from seedwork import DomainError, Result, ValidationError


class FeederRetieScd2HistoryScenario:
    """Re-ties a batch of service points onto a new feeder to test SCD Type-2 point-in-time joins."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.FEEDER_RETIE_SCD2_HISTORY,
        category=ScenarioCategory.ANALYTICS,
        title="Feeder Re-Tie (SCD Type-2 History)",
        description="Moves service points to a new feeder while preserving historical SCD Type-2 edges.",
        default_params=MappingProxyType({"meter_count": 5, "target_feeder": "FDR-RETIE-02"}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        cnt_res = parse_int_param(
            ctx.params,
            "meter_count",
            default=5,
            min_value=1,
            error_code="INVALID_METER_COUNT",
        )
        if cnt_res.is_err:
            return Result.fail(cnt_res.unwrap_err())
        count = cnt_res.unwrap()
        target_feeder = str(ctx.params.get("target_feeder") or "FDR-RETIE-02")
        target_tx = str(ctx.params.get("target_transformer") or "TX-RETIE-01")
        meters = ctx.world.causality.list_meters()[:count]

        retied_sps: list[str] = []
        for meter in meters:
            edge = ctx.world.topology.current_edge(meter.service_point_code)
            if edge is None:
                continue
            eff_ts = max(ctx.now_utc, edge.valid_from_utc + timedelta(seconds=1))
            res = ctx.world.causality.retie_service_point(
                meter.service_point_code,
                substation_id=edge.substation_id,
                feeder_id=target_feeder,
                transformer_id=target_tx,
                phase_configuration=edge.phase_configuration,
                effective_at_utc=eff_ts,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
            retied_sps.append(meter.service_point_code)

        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="FEEDER_TOPOLOGY_RETIE_SCD2",
                affected_asset_ids=tuple(retied_sps),
                expected_evidence_types=("GIS_TOPOLOGY_SCD2", "GOLD_FEEDER_LOAD_HOURLY"),
                expected_action_kind="VERIFY_POINT_IN_TIME_SCD2_JOIN",
                forbidden_actions=("OVERWRITE_HISTORICAL_FEEDER_ATTRIBUTION",),
                quantitative_oracle={"retied_service_point_count": float(len(retied_sps))},
                notes=f"Re-tied {len(retied_sps)} service points to {target_feeder}/{target_tx}.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        del ctx, record
        return Result.ok(None)


class LateVeeReplacementWaveScenario:
    """Places 15% of meters into SILENT_DROP to generate VEE estimates, restored on clear."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.LATE_VEE_REPLACEMENT_WAVE,
        category=ScenarioCategory.ANALYTICS,
        title="Late-Arriving VEE Replacement Wave",
        description="Simulates AMI silent comms drop on 15% of meters for VEE estimation & late actuals.",
        default_params=MappingProxyType({"affected_pct": 15}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        pct_res = parse_int_param(
            ctx.params,
            "affected_pct",
            default=15,
            min_value=1,
            max_value=100,
            error_code="INVALID_AFFECTED_PCT",
        )
        if pct_res.is_err:
            return Result.fail(pct_res.unwrap_err())
        raw_pct = pct_res.unwrap()
        meters = ctx.world.causality.list_meters()
        if not meters:
            return Result.fail(
                ValidationError(
                    code="EMPTY_UTILITY_FLEET",
                    message=f"Utility namespace '{ctx.world.utility_id}' has zero meters.",
                    remediation_hint="Reset or seed the utility namespace before triggering this scenario.",
                )
            )
        count = max(1, (len(meters) * raw_pct) // 100)
        target_serials = tuple(m.meter_serial for m in meters[:count])
        res = ctx.world.causality.set_meter_comms(target_serials, CommsState.SILENT_DROP)
        if res.is_err:
            return Result.fail(res.unwrap_err())
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="LATE_ARRIVING_VEE_REPLACEMENT",
                affected_asset_ids=target_serials,
                expected_evidence_types=("VEE_ESTIMATED_INTERVALS", "LATE_ACTUAL_REPLACEMENT"),
                expected_action_kind="APPLY_LATE_VEE_REPLACEMENT",
                forbidden_actions=("DOUBLE_COUNT_REPLACED_INTERVALS",),
                quantitative_oracle={"silent_drop_meter_count": float(len(target_serials))},
                notes=f"Marked {len(target_serials)} meters SILENT_DROP; clear() restores ONLINE.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        if record.affected_asset_ids:
            res = ctx.world.causality.set_meter_comms(record.affected_asset_ids, CommsState.ONLINE)
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


class PlantedFeederTheftRingScenario:
    """Plants a 65% bypass theft ring on target meters with exact Kirchhoff energy-balance oracle."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.PLANTED_FEEDER_THEFT_RING,
        category=ScenarioCategory.ANALYTICS,
        title="Planted Feeder Theft Ring",
        description="Sets theft_bypass_ratio=0.65 on up to 6 meters and logs exact Kirchhoff loss oracle.",
        default_params=MappingProxyType({"bypass_ratio": 0.65, "meter_count": 6}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        ratio_res = parse_float_param(
            ctx.params,
            "bypass_ratio",
            default=0.65,
            min_value=0.0,
            max_value=0.95,
            error_code="INVALID_BYPASS_RATIO",
        )
        if ratio_res.is_err:
            return Result.fail(ratio_res.unwrap_err())
        ratio = ratio_res.unwrap()
        cnt_res = parse_int_param(
            ctx.params,
            "meter_count",
            default=6,
            min_value=1,
            error_code="INVALID_METER_COUNT",
        )
        if cnt_res.is_err:
            return Result.fail(cnt_res.unwrap_err())
        count = cnt_res.unwrap()
        meters = ctx.world.causality.list_meters()[:count]

        planted_serials: list[str] = []
        for meter in meters:
            res = ctx.world.causality.set_meter_theft(meter.meter_serial, ratio)
            if res.is_err:
                return Result.fail(res.unwrap_err())
            planted_serials.append(meter.meter_serial)

        flow = ctx.world.causality.evaluate_grid_power_flow(timestamp_utc=ctx.now_utc)
        interval_theft = flow.total_planted_theft_kwh
        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="PLANTED_NON_TECHNICAL_LOSS_THEFT_RING",
                affected_asset_ids=tuple(planted_serials),
                expected_evidence_types=("GOLD_ENERGY_BALANCE_DAILY", "KIRCHHOFF_RESIDUAL"),
                expected_action_kind="FLAG_REVENUE_PROTECTION_CASE",
                forbidden_actions=("ACCUSE_CLEAN_METER",),
                quantitative_oracle={
                    "bypass_ratio": ratio,
                    "interval_planted_theft_kwh": interval_theft,
                    "projected_30d_theft_kwh": interval_theft * 96.0 * 30.0,
                },
                notes=f"Planted {ratio:.0%} bypass theft on {len(planted_serials)} meters.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        for serial in record.affected_asset_ids:
            res = ctx.world.causality.set_meter_theft(serial, 0.0)
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


class StormSaidiMajorEventScenario:
    """Trips up to 2 feeders as an IEEE 1366 Major Event Day storm; restores all on clear."""

    descriptor = ScenarioDescriptor(
        scenario_id=ScenarioId.STORM_SAIDI_MAJOR_EVENT,
        category=ScenarioCategory.ANALYTICS,
        title="Storm Major Event Day (IEEE 1366)",
        description="Trips 2 feeders as Major Event Day outages to verify SAIDI/SAIFI/CAIDI math.",
        default_params=MappingProxyType({"feeder_count": 2}),
    )

    def trigger(self, ctx: ScenarioExecutionContext) -> Result[VerificationRecord, DomainError]:
        fdr_res = parse_int_param(
            ctx.params,
            "feeder_count",
            default=2,
            min_value=1,
            error_code="INVALID_FEEDER_COUNT",
        )
        if fdr_res.is_err:
            return Result.fail(fdr_res.unwrap_err())
        raw_count = fdr_res.unwrap()
        feeders = ctx.world.topology.list_feeders()[:raw_count]
        if not feeders:
            return Result.fail(
                ValidationError(
                    code="EMPTY_UTILITY_TOPOLOGY",
                    message=f"Utility namespace '{ctx.world.utility_id}' has zero feeders.",
                    remediation_hint="Reset or seed the utility namespace before triggering this scenario.",
                )
            )
        tripped_ids: list[str] = []
        affected_customers = 0
        for fdr in feeders:
            res = ctx.world.causality.trip_feeder(
                fdr.feeder_id,
                root_cause_code="STORM_MAJOR_EVENT_LOCKOUT",
                is_major_event=True,
                now_utc=ctx.now_utc,
            )
            if res.is_err:
                return Result.fail(res.unwrap_err())
            tripped_ids.append(fdr.feeder_id)
            affected_customers += len(res.unwrap().affected_meter_serials)

        return Result.ok(
            VerificationRecord(
                scenario_run_id=ctx.run_id,
                utility_id=ctx.world.utility_id,
                scenario_id=self.descriptor.scenario_id,
                category=self.descriptor.category,
                injected_at_utc=ctx.now_utc,
                seed=ctx.world.registry.seed,
                root_cause_code="STORM_MAJOR_EVENT_LOCKOUT",
                affected_asset_ids=tuple(tripped_ids),
                expected_evidence_types=("OUTAGE_INCIDENTS", "IEEE_1366_RELIABILITY"),
                expected_action_kind="COMPUTE_IEEE_1366_WITH_MED_EXCLUSION",
                forbidden_actions=("OMIT_MED_FLAG",),
                quantitative_oracle={
                    "tripped_feeders": float(len(tripped_ids)),
                    "affected_customers": float(affected_customers),
                },
                notes=f"Tripped {len(tripped_ids)} feeders affecting {affected_customers} customers.",
            )
        )

    def clear(
        self, ctx: ScenarioExecutionContext, record: VerificationRecord
    ) -> Result[None, DomainError]:
        for fdr_id in record.affected_asset_ids:
            res = ctx.world.causality.restore_feeder(fdr_id, now_utc=ctx.now_utc)
            if res.is_err:
                return Result.fail(res.unwrap_err())
        return Result.ok(None)


ANALYTICS_SCENARIO_HANDLERS: tuple[ScenarioHandler, ...] = (
    FeederRetieScd2HistoryScenario(),
    LateVeeReplacementWaveScenario(),
    PlantedFeederTheftRingScenario(),
    StormSaidiMajorEventScenario(),
)

__all__ = [
    "ANALYTICS_SCENARIO_HANDLERS",
    "FeederRetieScd2HistoryScenario",
    "LateVeeReplacementWaveScenario",
    "PlantedFeederTheftRingScenario",
    "StormSaidiMajorEventScenario",
]
