/** Pure wire-to-domain mappers for GridTwin Control Plane HTTP responses. */

import type { z } from 'zod';
import type {
  backfillJobWireSchema,
  clockSnapshotWireSchema,
  componentWireSchema,
  verificationRecordWireSchema,
  overviewWireSchema,
  reconcileWireSchema,
  scenarioDescriptorWireSchema,
  topologyWireSchema,
} from '@/adapters/http/twin-schemas';
import type {
  BackfillJobResult,
  ClockSnapshot,
  VerificationRecord,
  OverviewSnapshot,
  ScenarioDescriptor,
  SystemComponentSnapshot,
  TopologySnapshot,
  TraceReconciliationSummary,
} from '@/domain/twin-models';

export function mapClock(w: z.infer<typeof clockSnapshotWireSchema>): ClockSnapshot {
  return {
    mode: w.mode,
    currentUtc: w.current_utc,
    speedMultiplier: w.speed_multiplier,
  };
}

export function mapOverview(w: z.infer<typeof overviewWireSchema>): OverviewSnapshot {
  return {
    utilityId: w.utility_id,
    scale: w.scale,
    seed: w.seed,
    namespaces: w.namespaces,
    clock: mapClock(w.clock),
    assets: {
      substations: w.assets.substations,
      feeders: w.assets.feeders,
      transformers: w.assets.transformers,
      metersTotal: w.assets.meters_total,
      metersEnergized: w.assets.meters_energized,
      metersOpenRemote: w.assets.meters_open_remote,
      metersFaulted: w.assets.meters_faulted,
      metersSilentComms: w.assets.meters_silent_comms,
      metersWithTheft: w.assets.meters_with_theft,
    },
    powerFlow: {
      evaluatedAtUtc: w.power_flow.evaluated_at_utc,
      totalMw: w.power_flow.total_mw,
      plantedTheftKwh: w.power_flow.planted_theft_kwh,
      substations: w.power_flow.substations.map((s) => ({
        substationId: s.substation_id,
        totalMw: s.total_mw,
        busVoltageKv: s.bus_voltage_kv,
        reportedMeterKwhSum: s.reported_meter_kwh_sum,
        plantedTheftKwh: s.planted_theft_kwh,
      })),
    },
    reliability: {
      totalCustomers: w.reliability.total_customers,
      totalCustomerInterruptions: w.reliability.total_customer_interruptions,
      saidiMinutes: w.reliability.saidi_minutes,
      saifiCount: w.reliability.saifi_count,
      caidiMinutes: w.reliability.caidi_minutes,
      majorEventOutages: w.reliability.major_event_outages,
    },
  };
}

export function mapTopology(w: z.infer<typeof topologyWireSchema>): TopologySnapshot {
  return {
    utilityId: w.utility_id,
    evaluatedAtUtc: w.evaluated_at_utc,
    substations: w.substations.map((s) => ({
      substationId: s.substation_id,
      nominalVoltageKv: s.nominal_voltage_kv,
      totalMw: s.power_flow.total_mw,
      plantedTheftKwh: s.power_flow.planted_theft_kwh,
    })),
    feeders: w.feeders.map((f) => ({
      feederId: f.feeder_id,
      substationId: f.substation_id,
      breakerState: f.breaker_state,
      weatherZone: f.weather_zone,
    })),
    transformers: w.transformers.map((t) => ({
      transformerId: t.transformer_id,
      feederId: t.feeder_id,
      substationId: t.substation_id,
      ratedKva: t.rated_kva,
      oilTempC: t.oil_temp_c,
      status: t.status,
      loadingPct: t.power_flow.loading_pct,
      totalKwh: t.power_flow.total_kwh,
      nonTechnicalLossKwh: t.power_flow.non_technical_loss_kwh,
    })),
    meters: w.meters.map((m) => ({
      meterSerial: m.meter_serial,
      servicePointCode: m.service_point_code,
      accountNumber: m.account_number,
      hesVendor: m.hes_vendor,
      premiseClass: m.premise_class,
      breakerState: m.breaker_state,
      commsState: m.comms_state,
      theftBypassRatio: m.theft_bypass_ratio,
      ctPtMultiplier: m.ct_pt_multiplier,
      isSolarBidirectional: m.is_solar_bidirectional,
      kwhTrue: m.reading.kwh_true,
      kwhPrimaryReported: m.reading.kwh_primary_reported,
      voltageV: m.reading.voltage_v,
    })),
  };
}

export function mapComponent(w: z.infer<typeof componentWireSchema>): SystemComponentSnapshot {
  return {
    componentId: w.component_id,
    kind: w.kind,
    mountPath: w.mount_path,
    loadProfile: w.load_profile,
    healthProfile: w.health_profile,
    eventsPerMinute: w.events_per_minute,
    batchSize: w.batch_size,
    emittedTotal: w.emitted_total,
    receivedTotal: w.received_total,
    duplicateAttempts: w.duplicate_attempts,
    emitErrors: w.emit_errors,
    faultCounts: w.fault_counts,
    lastTickAtUtc: w.last_tick_at_utc,
  };
}

export function mapScenario(w: z.infer<typeof scenarioDescriptorWireSchema>): ScenarioDescriptor {
  return {
    scenarioId: w.scenario_id,
    category: w.category,
    title: w.title,
    description: w.description,
    optInOnly: w.opt_in_only,
    defaultParams: w.default_params,
  };
}

export function mapVerificationRecord(w: z.infer<typeof verificationRecordWireSchema>): VerificationRecord {
  return {
    scenarioRunId: w.scenario_run_id,
    utilityId: w.utility_id,
    scenarioId: w.scenario_id,
    category: w.category,
    status: w.status,
    injectedAtUtc: w.injected_at_utc,
    clearedAtUtc: w.cleared_at_utc,
    seed: w.seed,
    rootCauseCode: w.root_cause_code,
    affectedAssetIds: w.affected_asset_ids,
    expectedEvidenceTypes: w.expected_evidence_types,
    expectedActionKind: w.expected_action_kind,
    forbiddenActions: w.forbidden_actions,
    quantitativeOracle: w.quantitative_oracle,
    notes: w.notes,
  };
}

export function mapBackfillJob(w: z.infer<typeof backfillJobWireSchema>): BackfillJobResult {
  return {
    jobId: w.job_id,
    utilityId: w.utility_id,
    mode: w.mode,
    status: w.status,
    days: w.days,
    startUtc: w.start_utc,
    endUtc: w.end_utc,
    meterCount: w.meter_count,
    intervalsGenerated: w.intervals_generated,
    chunksEmitted: w.chunks_emitted,
    bronzeUris: w.bronze_uris,
    normalizerValidRows: w.normalizer_valid_rows,
    normalizerQuarantinedRows: w.normalizer_quarantined_rows,
    totalTrueKwh: w.total_true_kwh,
    totalReportedKwh: w.total_reported_kwh,
    totalPlantedTheftKwh: w.total_planted_theft_kwh,
    elapsedMs: w.elapsed_ms,
    errorMessage: w.error_message,
  };
}

export function mapReconcile(
  w: z.infer<typeof reconcileWireSchema>,
): TraceReconciliationSummary {
  return {
    emittedCount: w.emitted_count,
    receivedCount: w.received_count,
    matchedCorrelationCount: w.matched_correlation_count,
    tracePropagatedCount: w.trace_propagated_count,
    correlationChainMatchedPct: w.correlation_chain_matched_pct,
    tracePropagationPct: w.trace_propagation_pct,
    duplicateSideEffects: w.duplicate_side_effects,
    p95LatencyMs: w.p95_latency_ms,
    p99LatencyMs: w.p99_latency_ms,
    slaWithinBudget: w.sla_within_budget,
  };
}
