import { z } from 'zod';
import {
  PipelineStageOutcomeKind,
  WorkflowBulkViewKind,
  WorkflowExecutionStatus,
  WorkflowPipelineStages,
  WorkflowTriggerKind,
} from '../../../domain';
import {
  LineageDeliverySummaryWireSchema,
  LineageTraceItemWireSchema,
  RecordRawEventLineageWireSchema,
} from './common';

const WorkflowStatusSchema = z.enum([
  WorkflowExecutionStatus.RUNNING,
  WorkflowExecutionStatus.COMPLETED,
  WorkflowExecutionStatus.PARTIAL,
  WorkflowExecutionStatus.FAILED,
  WorkflowExecutionStatus.CANCELED,
  WorkflowExecutionStatus.TERMINATED,
  WorkflowExecutionStatus.CONTINUED_AS_NEW,
  WorkflowExecutionStatus.TIMED_OUT,
  WorkflowExecutionStatus.UNKNOWN,
]);

const WorkflowTriggerKindSchema = z.enum([
  WorkflowTriggerKind.STREAM,
  WorkflowTriggerKind.SCHEDULED,
  WorkflowTriggerKind.MANUAL,
  WorkflowTriggerKind.WEBHOOK,
  WorkflowTriggerKind.EVENT,
]);

const WorkflowBulkViewKindSchema = z.enum([
  WorkflowBulkViewKind.INGEST_BATCHES,
  WorkflowBulkViewKind.BULK_EXTRACTIONS,
]);

export const WorkflowSummaryWireSchema = z.object({
  workflow_id: z.string(),
  run_id: z.string(),
  workflow_type: z.string(),
  display_name: z.string().optional(),
  tags: z.array(z.string()).default([]),
  trigger_label: z.string().optional(),
  target_summary: z.string().nullable().optional(),
  status: WorkflowStatusSchema,
  task_queue: z.string(),
  start_time_utc: z.string().nullable(),
  close_time_utc: z.string().nullable(),
  execution_duration_ms: z.number().nullable(),
  history_length: z.number(),
  records_summary: z.string().nullable().optional(),
});

export const WorkflowCatalogItemWireSchema = z.object({
  workflow_type: z.string(),
  display_name: z.string(),
  tags: z.array(z.string()).default([]),
  trigger_kind: WorkflowTriggerKindSchema,
  task_queue: z.string(),
  description: z.string(),
  entity_keys: z.array(z.string()).default([]),
  entity_filters: z.record(z.string(), z.record(z.string(), z.string())).default({}),
  bulk_view: WorkflowBulkViewKindSchema.nullable().optional(),
  is_system: z.boolean().default(false),
  connection_id: z.string().nullable().optional(),
  connection_entity_id: z.string().nullable().optional(),
  workflow_id_prefix: z.string().nullable().optional(),
  schedule_id: z.string().nullable().optional(),
  active_schedule_count: z.number().default(0),
  next_scheduled_run_utc: z.string().nullable().optional(),
  latest_run_id: z.string().nullable().optional(),
  latest_run_status: WorkflowStatusSchema.nullable().optional(),
  latest_run_started_at_utc: z.string().nullable().optional(),
});

export const WorkflowCatalogListWireSchema = z.object({
  items: z.array(WorkflowCatalogItemWireSchema),
});

export const WorkflowListWireSchema = z.object({
  items: z.array(WorkflowSummaryWireSchema),
  next_page_token: z.string().nullable(),
});

export const WorkflowBatchRecordWireSchema = z.object({
  entity_key: z.string(),
  record_id: z.string(),
  display_key: z.string(),
  secondary_key: z.string().nullable().optional(),
  summary: z.string().nullable().optional(),
  status: z.string().nullable().optional(),
  delivery_status: z.string().nullable().optional(),
});

export const WorkflowStageSummaryWireSchema = z.object({
  stage_id: z.string(),
  label: z.string(),
  outcome: z.enum([
    PipelineStageOutcomeKind.DATA_PROCESSED,
    PipelineStageOutcomeKind.NO_NEW_DATA,
    PipelineStageOutcomeKind.UNCHANGED_SKIPPED,
    PipelineStageOutcomeKind.DELIVERED,
    PipelineStageOutcomeKind.PARTIAL,
    PipelineStageOutcomeKind.FAILED,
    PipelineStageOutcomeKind.RUNNING,
    PipelineStageOutcomeKind.NOT_APPLICABLE,
  ]),
  headline: z.string(),
  detail: z.string().nullable().optional(),
  record_count: z.number().int().nonnegative().default(0),
});

export const WorkflowRunPipelineSummaryWireSchema = z.object({
  stages_shape: z.enum([
    WorkflowPipelineStages.INBOUND_PROCESS,
    WorkflowPipelineStages.INBOUND_PROCESS_OUTBOUND,
    WorkflowPipelineStages.PROCESS_OUTBOUND,
  ]),
  headline: z.string(),
  records_fetched: z.number().int().nonnegative().default(0),
  records_processed: z.number().int().nonnegative().default(0),
  records_quarantined: z.number().int().nonnegative().default(0),
  records_delivered: z.number().int().nonnegative().default(0),
  stages: z.array(WorkflowStageSummaryWireSchema).default([]),
});

export const WorkflowDetailWireSchema = z.object({
  summary: WorkflowSummaryWireSchema,
  steps: z.array(
    z.object({
      event_id: z.number(),
      step_kind: z.string(),
      name: z.string(),
      status: z.string(),
      attempt: z.number(),
      timestamp_utc: z.string().nullable(),
      duration_ms: z.number().nullable(),
      error_message: z.string().nullable(),
    }),
  ),
  history_truncated: z.boolean(),
  total_history_length: z.number(),
  trace_id: z.string().nullable().optional(),
  correlation_id: z.string().nullable().optional(),
  raw_event: RecordRawEventLineageWireSchema.nullable().optional(),
  quarantined_events: z.array(RecordRawEventLineageWireSchema).optional(),
  deliveries: z.array(LineageDeliverySummaryWireSchema).optional(),
  batch_records: z.array(WorkflowBatchRecordWireSchema).optional(),
  batch_records_total: z.number().int().nonnegative().optional(),
  traces: z.array(LineageTraceItemWireSchema).optional(),
  pipeline_summary: WorkflowRunPipelineSummaryWireSchema.nullable().optional(),
});

export const ScheduleListWireSchema = z.object({
  items: z.array(
    z.object({
      schedule_id: z.string(),
      workflow_type: z.string(),
      display_name: z.string().optional(),
      tags: z.array(z.string()).default([]),
      target_summary: z.string().nullable().optional(),
      paused: z.boolean(),
      notes: z.string().nullable(),
      cadence_label: z.string(),
      next_action_utc: z.string().nullable(),
      recent_action_count: z.number(),
    }),
  ),
  next_page_token: z.string().nullable(),
});

export const WorkflowActionWireSchema = z.object({
  status: z.string(),
  resource_id: z.string(),
  audit_log_id: z.string(),
});
