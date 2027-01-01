import { z } from 'zod';
import { DiagnosisSeverity } from '../../../domain';
import {
  BatchStatusSchema,
  ExtractionJobStatusSchema,
  ExtractionSliceStatusSchema,
  LineageDeliverySummaryWireSchema,
  LineageTraceItemWireSchema,
  RecordRawEventLineageWireSchema,
  ReplayStageSchema,
  ReplayStatusSchema,
  ReplayTargetTypeSchema,
} from './common';
import { WorkflowLinkNodeWireSchema } from './workflows';

export const HealthKpiCardWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  entity_key: z.string(),
  value: z.number(),
  severity_exceeded: z.boolean().default(false),
});

export const HealthOverviewWireSchema = z.object({
  instance_id: z.string(),
  env: z.string(),
  computed_at_utc: z.string(),
  inbound_events_24h: z.number(),
  quarantined_events_24h: z.number(),
  deliveries_succeeded_24h: z.number(),
  deliveries_failed_24h: z.number(),
  delivery_success_rate_pct: z.number().nullable(),
  active_workflows: z.number(),
  failed_workflows_24h: z.number(),
  active_connections: z.number(),
  unhealthy_connections: z.number(),
  waiting_correlations: z.number(),
  expired_correlations_24h: z.number(),
  extra_kpis: z.array(HealthKpiCardWireSchema).default([]),
});

export const PipelineStageNodeWireSchema = z.object({
  stage_id: z.string(),
  label: z.string(),
  kind: z.string(),
  processed_24h: z.number(),
  failed_24h: z.number(),
  lag_count: z.number(),
});

export const PipelineEdgeWireSchema = z.object({
  source_stage_id: z.string(),
  target_stage_id: z.string(),
});

export const PipelineSummaryWireSchema = z.object({
  pipeline_id: z.string(),
  name: z.string(),
  stages: z.array(PipelineStageNodeWireSchema),
  edges: z.array(PipelineEdgeWireSchema),
});

export const PipelinesListWireSchema = z.object({
  items: z.array(PipelineSummaryWireSchema),
});

export const BatchManifestWireSchema = z.object({
  id: z.string(),
  hes_vendor: z.string(),
  hes_endpoint_key: z.string(),
  correlation_id: z.string().nullable(),
  bronze_uri: z.string(),
  bronze_sha256: z.string(),
  bronze_bytes: z.number(),
  silver_uri: z.string().nullable(),
  quarantine_uri: z.string().nullable(),
  raw_row_count: z.number(),
  valid_row_count: z.number(),
  quarantined_row_count: z.number(),
  duplicate_row_count: z.number(),
  is_zero_loss_balanced: z.boolean(),
  status: BatchStatusSchema,
  received_at_utc: z.string(),
  normalized_at_utc: z.string().nullable(),
});

export const BatchesListWireSchema = z.object({
  items: z.array(BatchManifestWireSchema),
  total_count: z.number(),
});

export const RawSnippetWireSchema = z.object({
  batch_id: z.string(),
  bronze_uri: z.string(),
  bronze_sha256: z.string(),
  offset: z.number(),
  bytes_returned: z.number(),
  content_utf8: z.string(),
});

export const QuarantineRowWireSchema = z.object({
  meter_serial: z.string(),
  reason_code: z.string().min(1),
  remediation_hint: z.string(),
  interval_start_utc: z.string().nullable(),
  obis_code: z.string().nullable(),
  raw_value: z.string().nullable(),
  detail: z.string().nullable(),
  raw_byte_offset: z.number().nullable(),
  raw_byte_length: z.number().nullable(),
});

export const QuarantinePageWireSchema = z.object({
  batch_id: z.string(),
  total_count: z.number(),
  rows: z.array(QuarantineRowWireSchema),
});

export const ReprocessQuarantineWireSchema = z.object({
  batch_id: z.string(),
  quarantine_uri: z.string(),
  reprocess_workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const ExtractionJobWireSchema = z.object({
  id: z.string(),
  correlation_id: z.string(),
  temporal_workflow_id: z.string(),
  requested_by_system: z.string(),
  range_start_utc: z.string(),
  range_end_utc: z.string(),
  delivery_mode: z.string(),
  total_slices: z.number(),
  completed_slices: z.number(),
  failed_slices: z.number(),
  status: ExtractionJobStatusSchema,
  created_at_utc: z.string(),
  completed_at_utc: z.string().nullable(),
});

export const ExtractionsListWireSchema = z.object({
  items: z.array(ExtractionJobWireSchema),
  total_count: z.number(),
});

export const ExtractionSliceWireSchema = z.object({
  id: z.string(),
  job_id: z.string(),
  hes_vendor: z.string(),
  hes_endpoint_key: z.string(),
  slice_start_utc: z.string(),
  slice_end_utc: z.string(),
  meter_count: z.number(),
  status: ExtractionSliceStatusSchema,
  batch_manifest_id: z.string().nullable(),
  last_error_code: z.string().nullable(),
  last_error_detail: z.string().nullable(),
  dispatched_at_utc: z.string().nullable(),
  completed_at_utc: z.string().nullable(),
});

export const LiveExtractionProgressWireSchema = z.object({
  correlation_id: z.string(),
  total_slices: z.number(),
  dispatched_slices: z.number(),
  completed_slices: z.number(),
  failed_slices: z.number(),
  timed_out_slices: z.number(),
});

export const ExtractionDetailWireSchema = z.object({
  job: ExtractionJobWireSchema,
  slices: z.array(ExtractionSliceWireSchema),
  live_progress: LiveExtractionProgressWireSchema.nullable(),
});

export const SliceReplayWireSchema = z.object({
  job_id: z.string(),
  slice_id: z.string(),
  replay_workflow_id: z.string(),
  audit_log_id: z.string(),
});

export const DeliveryReplayWireSchema = z.object({
  delivery_id: z.string(),
  replay_id: z.string(),
  new_trace_id: z.string(),
  audit_log_id: z.string(),
  was_idempotency_hit: z.boolean(),
});

export const DiagnosisCardWireSchema = z.object({
  severity: z.enum([
    DiagnosisSeverity.ERROR,
    DiagnosisSeverity.WARNING,
    DiagnosisSeverity.INFO,
    DiagnosisSeverity.HEALTHY,
  ]),
  has_failures: z.boolean().optional(),
  headline: z.string(),
  remediation_hint: z.string().nullable().default(''),
});

export const LineageMatchedRecordWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  record_id: z.string(),
  display_key: z.string(),
  pii_protected: z.boolean().default(false),
  data: z.record(z.string(), z.unknown()),
});

export const LineageRelatedRecordWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  relationship_label: z.string(),
  direction: z.string(),
  record_id: z.string(),
  display_key: z.string(),
  data: z.record(z.string(), z.unknown()),
});

export const LineageGemEntryWireSchema = z.object({
  id: z.string(),
  group_id: z.string(),
  connection_id: z.string(),
  external_system: z.string(),
  external_entity: z.string(),
  external_id: z.string(),
  entity_type: z.string(),
  lifecycle_state: z.string(),
  last_operation: z.string(),
  sync_status: z.string(),
  last_trace_id: z.string().nullable(),
  last_error_code: z.string().nullable(),
  last_error_summary: z.string().nullable(),
});

export const LineageSearchWireSchema = z.object({
  query: z.string(),
  pii_masked: z.boolean().default(true),
  diagnosis: DiagnosisCardWireSchema,
  matched_records: z.array(LineageMatchedRecordWireSchema).default([]),
  related_records: z.array(LineageRelatedRecordWireSchema).default([]),
  raw_events: z.array(RecordRawEventLineageWireSchema).default([]),
  traces: z.array(LineageTraceItemWireSchema).default([]),
  deliveries: z.array(LineageDeliverySummaryWireSchema).default([]),
  gem_entries: z.array(LineageGemEntryWireSchema).default([]),
  workflow_links: z.array(WorkflowLinkNodeWireSchema).default([]),
});

export const AuditLogItemWireSchema = z.object({
  id: z.string(),
  actor_subject: z.string(),
  action: z.string(),
  resource_type: z.string(),
  resource_id: z.string(),
  reason: z.string(),
  metadata: z.record(z.string(), z.string()),
  created_at_utc: z.string(),
});

export const AuditLogListWireSchema = z.object({
  items: z.array(AuditLogItemWireSchema),
  total_count: z.number(),
});

export const ReplayPreviewWireSchema = z.object({
  target_id: z.string(),
  target_type: ReplayTargetTypeSchema,
  target_stage: ReplayStageSchema,
  affected_entity_count: z.number(),
  total_record_count: z.number(),
  window_start_utc: z.string(),
  window_end_utc: z.string(),
  estimated_duration_seconds: z.number(),
  will_deliver_to_egress: z.boolean(),
  requires_idempotency_key: z.boolean(),
});

export const ReplayExecuteWireSchema = z.object({
  replay_id: z.string(),
  trace_id: z.string(),
  target_stage: ReplayStageSchema,
  target_type: ReplayTargetTypeSchema,
  target_id: z.string(),
  status: ReplayStatusSchema,
  initiated_at_utc: z.string(),
  audit_log_id: z.string(),
  was_idempotency_hit: z.boolean(),
});
