import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type {
  DataEntityCatalogItem,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  EntityGroupDetail,
  OrphanQualityReport,
} from '../../../domain';
import type { ListEntityRecordsParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  DataEntitiesCatalogWireSchema,
  EntityGroupDetailWireSchema,
  OrphanQualityWireSchema,
} from '../schemas';
import {
  mapColumnSchema,
  parseEntityRecordDetailResponse,
  parseEntityRecordsResponse,
} from './mappers';

export class DataExplorerHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listDataEntities(
    signal?: AbortSignal,
  ): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/entities', { signal });
    return parseAndMapResult(
      raw,
      DataEntitiesCatalogWireSchema,
      (w) =>
        w.entities.map((e) => ({
          entityKey: e.entity_key,
          label: e.label,
          canonicalEntityType: e.canonical_entity_type,
          primaryKey: e.primary_key,
          storageTier: e.storage_tier,
          piiProtected: e.pii_protected,
          totalCount: e.total_count,
          columns: e.columns.map((c) => mapColumnSchema(c)),
        })),
      'GET /api/v1/data/entities',
      this.logger,
    );
  }

  public async listDataEntityRecords(
    params: ListEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(params.entityKey)}/records`,
      {
        signal,
        params: {
          ...params.extraFilters,
          q: params.query,
          connection_id: params.connectionId,
          status: params.status,
          batch_id: params.batchId,
          obis_code: params.obisCode,
          limit: params.limit,
          offset: params.offset,
        },
      },
    );
    return parseEntityRecordsResponse(
      raw,
      'GET /api/v1/data/entities/{entity_key}/records',
      this.logger,
    );
  }

  public async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/data/entities/${encodeURIComponent(entityKey)}/records/${encodeURIComponent(recordId)}`,
      { signal },
    );
    return parseEntityRecordDetailResponse(
      raw,
      'GET /api/v1/data/entities/{entity_key}/records/{record_id}',
      this.logger,
    );
  }

  public async getOrphanQualityReport(
    signal?: AbortSignal,
  ): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/data/quality/orphans', { signal });
    return parseAndMapResult(
      raw,
      OrphanQualityWireSchema,
      (w) => ({
        totalOrphanCount: w.total_orphan_count,
        checks: w.checks.map((c) => ({
          checkKey: c.check_key,
          label: c.label,
          sourceEntityKey: c.source_entity_key,
          targetEntityKey: c.target_entity_key,
          orphanCount: c.orphan_count,
          sampleKeys: c.sample_keys,
        })),
      }),
      'GET /api/v1/data/quality/orphans',
      this.logger,
    );
  }

  public async getEntityGroupDetail(
    groupId: string,
    entityType?: string,
    signal?: AbortSignal,
  ): Promise<Result<EntityGroupDetail, ApiProblem>> {
    const raw = await this.http.get<unknown>(
      `/api/v1/entity-map/groups/${encodeURIComponent(groupId)}`,
      {
        signal,
        params: entityType ? { entity_type: entityType } : undefined,
      },
    );
    return parseAndMapResult(
      raw,
      EntityGroupDetailWireSchema,
      (w) => ({
        groupId: w.group_id,
        entityType: w.entity_type,
        naturalKey: w.natural_key ?? null,
        gemEntries: w.gem_entries.map((g) => ({
          id: g.id,
          groupId: g.group_id,
          entityType: g.entity_type,
          canonicalRowId: g.canonical_row_id,
          connectionId: g.connection_id,
          externalSystem: g.external_system,
          externalEntity: g.external_entity,
          externalId: g.external_id,
          naturalKey: g.natural_key ?? null,
          isOrigin: g.is_origin,
          lifecycleState: g.lifecycle_state,
          matchStatus: g.match_status,
          syncStatus: g.sync_status,
          lastOperation: g.last_operation,
          lastTraceId: g.last_trace_id ?? null,
          lastErrorCode: g.last_error_code ?? null,
          lastErrorSummary: g.last_error_summary ?? null,
          lastSyncedAtUtc: g.last_synced_at_utc ?? null,
          updatedAtUtc: g.updated_at_utc,
        })),
        appRecords: w.app_records.map((r) => ({
          id: r.id,
          connectionId: r.connection_id ?? null,
          externalEntityId: r.external_entity_id ?? null,
          groupId: r.group_id ?? null,
          isPrimary: r.is_primary,
          naturalKey: r.natural_key,
          lifecycleStatus: r.lifecycle_status,
          recordLifecycleState: r.record_lifecycle_state,
          fields: r.fields,
          updatedAtUtc: r.updated_at_utc ?? null,
        })),
        fieldDiffs: w.field_diffs.map((d) => ({
          fieldName: d.field_name,
          hasDrift: d.has_drift,
          valuesByConnection: d.values_by_connection,
        })),
      }),
      'GET /api/v1/entity-map/groups/{group_id}',
      this.logger,
    );
  }
}
