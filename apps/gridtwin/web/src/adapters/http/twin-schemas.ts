/** Strict Zod v4 wire schemas validating GridTwin Control Plane (/twin/*) JSON responses. */

import { z } from 'zod';

export const clockModeSchema = z.enum([
  'LIVE_REALTIME',
  'LIVE_ACCELERATED',
  'FROZEN',
  'BACKFILL',
]);

export const loadProfileSchema = z.enum(['PAUSED', 'NORMAL', 'PEAK', 'CRITICAL']);
export const healthProfileSchema = z.enum(['HEALTHY', 'DEGRADED', 'FAULTED']);
export const feederBreakerSchema = z.enum(['CLOSED', 'TRIPPED', 'LOCKED_OUT']);
export const transformerStatusSchema = z.enum(['HEALTHY', 'OVERLOADED', 'TRIPPED']);
export const meterBreakerSchema = z.enum(['CLOSED', 'OPEN_REMOTE', 'DE_ENERGIZED_FAULT']);
export const commsStateSchema = z.enum(['ONLINE', 'SILENT_DROP']);
export const scenarioCategorySchema = z.enum(['INTEGRATION', 'ANALYTICS', 'AI_AGENT', 'RED_TEAM']);
export const scenarioRunStatusSchema = z.enum(['ACTIVE', 'CLEARED']);
export const backfillModeSchema = z.enum(['BRONZE_DROP', 'IN_PROCESS_NORMALIZER']);
export const backfillJobStatusSchema = z.enum(['COMPLETED', 'FAILED']);

export const clockSnapshotWireSchema = z.object({
  mode: clockModeSchema,
  current_utc: z.string(),
  speed_multiplier: z.number(),
});

export const substationFlowWireSchema = z.object({
  substation_id: z.string(),
  total_mw: z.number(),
  bus_voltage_kv: z.number(),
  reported_meter_kwh_sum: z.number(),
  planted_theft_kwh: z.number(),
});

export const overviewWireSchema = z.object({
  utility_id: z.string(),
  scale: z.string(),
  seed: z.number(),
  namespaces: z.array(z.string()).default(['default']),
  clock: clockSnapshotWireSchema,
  assets: z.object({
    substations: z.number(),
    feeders: z.number(),
    transformers: z.number(),
    meters_total: z.number(),
    meters_energized: z.number(),
    meters_open_remote: z.number(),
    meters_faulted: z.number(),
    meters_silent_comms: z.number(),
    meters_with_theft: z.number(),
  }),
  power_flow: z.object({
    evaluated_at_utc: z.string(),
    total_mw: z.number(),
    planted_theft_kwh: z.number(),
    substations: z.array(substationFlowWireSchema),
  }),
  reliability: z.object({
    total_customers: z.number(),
    total_customer_interruptions: z.number(),
    saidi_minutes: z.number(),
    saifi_count: z.number(),
    caidi_minutes: z.number(),
    major_event_outages: z.number(),
  }),
});

export const topologyWireSchema = z.object({
  utility_id: z.string(),
  evaluated_at_utc: z.string(),
  substations: z.array(
    z.object({
      substation_id: z.string(),
      nominal_voltage_kv: z.number(),
      power_flow: z.object({
        total_mw: z.number(),
        planted_theft_kwh: z.number(),
      }),
    }),
  ),
  feeders: z.array(
    z.object({
      feeder_id: z.string(),
      substation_id: z.string(),
      breaker_state: feederBreakerSchema,
      weather_zone: z.string(),
    }),
  ),
  transformers: z.array(
    z.object({
      transformer_id: z.string(),
      feeder_id: z.string(),
      substation_id: z.string(),
      rated_kva: z.number(),
      oil_temp_c: z.number(),
      status: transformerStatusSchema,
      power_flow: z.object({
        loading_pct: z.number(),
        total_kwh: z.number(),
        non_technical_loss_kwh: z.number(),
      }),
    }),
  ),
  meters: z.array(
    z.object({
      meter_serial: z.string(),
      service_point_code: z.string(),
      account_number: z.string(),
      hes_vendor: z.string(),
      premise_class: z.string(),
      breaker_state: meterBreakerSchema,
      comms_state: commsStateSchema,
      theft_bypass_ratio: z.number(),
      ct_pt_multiplier: z.number(),
      is_solar_bidirectional: z.boolean(),
      reading: z.object({
        kwh_true: z.number(),
        kwh_primary_reported: z.number(),
        voltage_v: z.number(),
      }),
    }),
  ),
});

export const componentWireSchema = z.object({
  component_id: z.string(),
  kind: z.string(),
  mount_path: z.string(),
  load_profile: loadProfileSchema,
  health_profile: healthProfileSchema,
  events_per_minute: z.number(),
  batch_size: z.number(),
  emitted_total: z.number(),
  received_total: z.number(),
  duplicate_attempts: z.number(),
  emit_errors: z.number(),
  fault_counts: z.record(z.string(), z.number()),
  last_tick_at_utc: z.string().nullable(),
});

export const componentsListWireSchema = z.object({
  components: z.array(componentWireSchema),
});

export const scenarioDescriptorWireSchema = z.object({
  scenario_id: z.string(),
  category: scenarioCategorySchema,
  title: z.string(),
  description: z.string(),
  opt_in_only: z.boolean(),
  default_params: z.record(z.string(), z.unknown()),
});

export const scenariosListWireSchema = z.object({
  scenarios: z.array(scenarioDescriptorWireSchema),
});

export const verificationRecordWireSchema = z.object({
  scenario_run_id: z.string(),
  utility_id: z.string(),
  scenario_id: z.string(),
  category: scenarioCategorySchema,
  status: scenarioRunStatusSchema,
  injected_at_utc: z.string(),
  cleared_at_utc: z.string().nullable(),
  seed: z.number(),
  root_cause_code: z.string(),
  affected_asset_ids: z.array(z.string()),
  expected_evidence_types: z.array(z.string()),
  expected_action_kind: z.string(),
  forbidden_actions: z.array(z.string()),
  quantitative_oracle: z.record(z.string(), z.number()),
  notes: z.string(),
});

export const verificationLedgerWireSchema = z.object({
  total: z.number(),
  active_count: z.number(),
  records: z.array(verificationRecordWireSchema),
});

export const backfillJobWireSchema = z.object({
  job_id: z.string(),
  utility_id: z.string(),
  mode: backfillModeSchema,
  status: backfillJobStatusSchema,
  days: z.number(),
  start_utc: z.string(),
  end_utc: z.string(),
  meter_count: z.number(),
  intervals_generated: z.number(),
  chunks_emitted: z.number(),
  bronze_uris: z.array(z.string()),
  normalizer_valid_rows: z.number(),
  normalizer_quarantined_rows: z.number(),
  total_true_kwh: z.number(),
  total_reported_kwh: z.number(),
  total_planted_theft_kwh: z.number(),
  elapsed_ms: z.number(),
  error_message: z.string().nullable(),
});

export const backfillJobsListWireSchema = z.object({
  jobs: z.array(backfillJobWireSchema),
});

export const reconcileWireSchema = z.object({
  emitted_count: z.number(),
  received_count: z.number(),
  matched_correlation_count: z.number(),
  trace_propagated_count: z.number(),
  correlation_chain_matched_pct: z.number(),
  trace_propagation_pct: z.number(),
  duplicate_side_effects: z.number(),
  p95_latency_ms: z.number(),
  p99_latency_ms: z.number(),
  sla_within_budget: z.boolean(),
});

export const apiErrorWireSchema = z.object({
  error: z.string().optional(),
  message: z.string().optional(),
  remediation_hint: z.string().optional(),
});
