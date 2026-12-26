import { z } from 'zod';
import { DataEntityStorageTier, EntityColumnDataType } from '../../../domain';
import {
  LineageBatchSummaryWireSchema,
  LineageDeliverySummaryWireSchema,
  LineageTraceItemWireSchema,
  RecordRawEventLineageWireSchema,
} from './common';

export const EntityColumnDataTypeSchema = z.enum([
  EntityColumnDataType.STRING,
  EntityColumnDataType.NUMBER,
  EntityColumnDataType.INTEGER,
  EntityColumnDataType.BOOLEAN,
  EntityColumnDataType.TIMESTAMP,
  EntityColumnDataType.ENUM,
  EntityColumnDataType.BADGE,
]);

export const DataEntityStorageTierSchema = z.enum([
  DataEntityStorageTier.POSTGRES,
  DataEntityStorageTier.LAKEHOUSE_PARQUET,
]);

export const EntityColumnSchemaWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  data_type: EntityColumnDataTypeSchema,
  primary: z.boolean(),
  pii: z.boolean(),
  filterable: z.boolean(),
  sortable: z.boolean(),
  hidden_by_default: z.boolean(),
});

export const DataEntityCatalogItemWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  canonical_entity_type: z.string(),
  primary_key: z.string(),
  storage_tier: DataEntityStorageTierSchema,
  pii_protected: z.boolean(),
  total_count: z.number(),
  columns: z.array(EntityColumnSchemaWireSchema),
});

export const DataEntitiesCatalogWireSchema = z.object({
  entities: z.array(DataEntityCatalogItemWireSchema),
});

export const DataEntityRecordsWireSchema = z.object({
  entity_key: z.string(),
  label: z.string(),
  total_count: z.number(),
  limit: z.number(),
  offset: z.number(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  rows: z.array(z.record(z.string(), z.unknown())),
});

export const DataRecordContextItemWireSchema = z.object({
  key: z.string(),
  label: z.string(),
  value: z.string(),
  target_entity_key: z.string().nullable().optional(),
  target_record_id: z.string().nullable().optional(),
  search_entity_key: z.string().nullable().optional(),
  search_query: z.string().nullable().optional(),
});

export const DataEntityRecordDetailWireSchema = z.object({
  entity_key: z.string(),
  record_id: z.string(),
  pii_masked: z.boolean(),
  columns: z.array(EntityColumnSchemaWireSchema),
  data: z.record(z.string(), z.unknown()),
  lineage: z
    .object({
      context_items: z.array(DataRecordContextItemWireSchema).default([]),
      raw_event: RecordRawEventLineageWireSchema.nullable().optional(),
      batches: z.array(LineageBatchSummaryWireSchema).default([]),
      deliveries: z.array(LineageDeliverySummaryWireSchema).default([]),
      gem_entries: z
        .array(
          z.object({
            external_system: z.string(),
            external_id: z.string(),
            entity_type: z.string(),
          }),
        )
        .default([]),
      traces: z.array(LineageTraceItemWireSchema).default([]),
      workflow_id: z.string().nullable().optional(),
    })
    .default({ context_items: [], batches: [], deliveries: [], gem_entries: [], traces: [] }),
});

export const OrphanQualityCheckWireSchema = z.object({
  check_key: z.string(),
  label: z.string(),
  source_entity_key: z.string(),
  target_entity_key: z.string(),
  orphan_count: z.number(),
  sample_keys: z.array(z.string()),
});

export const OrphanQualityWireSchema = z.object({
  total_orphan_count: z.number(),
  checks: z.array(OrphanQualityCheckWireSchema),
});
