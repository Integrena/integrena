import { type ApiProblem, ok, type Result } from '@integrena/ui/network';
import {
  type DataEntityCatalogItem,
  type DataEntityRecordDetail,
  type DataEntityRecordsPage,
  type EntityGroupDetail,
  type OrphanQualityReport,
} from '../../domain';
import type { ListEntityRecordsParams } from '../../ports';
import type { InMemoryRepoContext } from './context';
import { SEED_DATA_CATALOG, SEED_ENTITY_ROWS_BY_KEY } from './data-explorer-fixtures';

export class InMemoryDataExplorerStore {
  private readonly ctx: InMemoryRepoContext;

  constructor(ctx: InMemoryRepoContext) {
    this.ctx = ctx;
  }

  public async listDataEntities(): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>> {
    const forced = this.ctx.consumeForcedError<readonly DataEntityCatalogItem[]>();
    if (forced) return forced;
    return ok(SEED_DATA_CATALOG);
  }

  public async listDataEntityRecords(
    params: ListEntityRecordsParams,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordsPage>();
    if (forced) return forced;
    const spec =
      SEED_DATA_CATALOG.find((item) => item.entityKey === params.entityKey) ?? SEED_DATA_CATALOG[0]!;
    let filtered = SEED_ENTITY_ROWS_BY_KEY[spec.entityKey] ?? [];
    if (params.connectionId) {
      filtered = filtered.filter((row) => row['source_connection_id'] === params.connectionId);
    }
    if (params.status) {
      const targetStatus = params.status.trim().toUpperCase();
      filtered = filtered.filter(
        (row) =>
          String(row['lifecycle_status'] ?? row['status'] ?? '').toUpperCase() === targetStatus ||
          String(row['hes_vendor'] ?? '').toLowerCase() === params.status?.trim().toLowerCase(),
      );
    }
    if (params.batchId) {
      filtered = filtered.filter((row) => row['source_batch_id'] === params.batchId);
    }
    if (params.obisCode) {
      filtered = filtered.filter((row) => row['obis_code'] === params.obisCode);
    }
    if (params.extraFilters) {
      for (const [key, expected] of Object.entries(params.extraFilters)) {
        const cleanExpected = expected.trim().toLowerCase();
        if (!cleanExpected) continue;
        filtered = filtered.filter(
          (row) => String(row[key] ?? '').trim().toLowerCase() === cleanExpected,
        );
      }
    }
    const q = params.query?.trim().toLowerCase();
    if (q) {
      filtered = filtered.filter((row) =>
        Object.values(row).some((val) => String(val ?? '').toLowerCase().includes(q)),
      );
    }
    const offset = params.offset ?? 0;
    const limit = params.limit ?? 50;
    return ok({
      entityKey: spec.entityKey,
      label: spec.label,
      totalCount: filtered.length,
      limit,
      offset,
      piiMasked: spec.piiProtected,
      columns: spec.columns,
      rows: filtered.slice(offset, offset + limit),
    });
  }

  public async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<DataEntityRecordDetail>();
    if (forced) return forced;
    return ok(this.buildRecordDetailFixture(entityKey, recordId));
  }

  public buildRecordDetailFixture(entityKey: string, recordId: string): DataEntityRecordDetail {
    const spec =
      SEED_DATA_CATALOG.find((item) => item.entityKey === entityKey) ?? SEED_DATA_CATALOG[0]!;
    const isMeterEvent = spec.entityKey === 'meter_events';
    return {
      entityKey: spec.entityKey,
      recordId,
      piiMasked: spec.piiProtected,
      columns: spec.columns,
      data: isMeterEvent
        ? {
            id: recordId,
            external_event_id: 'HES_LANDIS_GYR-T00001-00001',
            event_category: 'OUTAGE',
            event_type_code: '3.26.0.85',
            meter_serial: 'M-100',
            hes_vendor: 'landis_gyr',
            severity: 'FEEDER',
            status: 'ESCALATED',
            feeder_id: 'FDR-7',
            transformer_id: 'TX-42',
            service_point_id: 'SP-100',
            detected_at_utc: '2026-12-08T11:30:00Z',
          }
        : {
            id: recordId,
            meter_serial: 'M-100',
            service_point_code: 'SP-100',
            model_code: 'E650',
            iana_timezone: 'America/Chicago',
            lifecycle_status: 'ENERGIZED',
          },
      lineage: {
        contextItems: [
          ...(isMeterEvent
            ? [
                {
                  key: 'meter_serial',
                  label: 'Meter Serial',
                  value: 'M-100',
                  targetEntityKey: 'meter_assets',
                  targetRecordId: 'M-100',
                  searchEntityKey: null,
                  searchQuery: null,
                },
              ]
            : []),
          {
            key: 'service_point_code',
            label: 'Service Point',
            value: 'SP-100',
            targetEntityKey: 'service_points',
            targetRecordId: 'SP-100',
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'premise_code',
            label: 'Premise Code',
            value: 'PRM-100',
            targetEntityKey: 'premises',
            targetRecordId: 'PRM-100',
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'account_number',
            label: 'Account Number',
            value: 'ACC-1001',
            targetEntityKey: 'consumers',
            targetRecordId: 'ACC-1001',
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'hes_binding',
            label: 'HES Binding',
            value: 'landis_gyr (lg-west-01)',
            targetEntityKey: null,
            targetRecordId: null,
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'hes_device_id',
            label: 'HES Device ID',
            value: 'DEV-LG-100',
            targetEntityKey: null,
            targetRecordId: null,
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'substation_id',
            label: 'Substation',
            value: 'SUB-01',
            targetEntityKey: null,
            targetRecordId: null,
            searchEntityKey: null,
            searchQuery: null,
          },
          {
            key: 'feeder_id',
            label: 'Feeder',
            value: 'FDR-7',
            targetEntityKey: null,
            targetRecordId: null,
            searchEntityKey: 'meter_events',
            searchQuery: 'FDR-7',
          },
          {
            key: 'transformer_id',
            label: 'Transformer',
            value: 'TX-42',
            targetEntityKey: null,
            targetRecordId: null,
            searchEntityKey: null,
            searchQuery: null,
          },
        ],
        rawEvent: {
          id: 'ig_rev_01J9REV0001',
          sourceSystem: isMeterEvent ? 'landis_gyr' : 'sap_isu',
          eventType: isMeterEvent ? 'stream:energy.outages.realtime' : 'sync.meter_assets',
          status: 'NORMALIZED',
          payloadSha256: 'a'.repeat(64),
          payloadBytes: 512,
          bronzeUri: null,
          receivedAtUtc: '2026-12-08T11:00:00Z',
        },
        batches: [
          {
            id: 'ig_bat_01J9AMI0001',
            hesVendor: 'landis_gyr',
            bronzeUri: 'bronze/landis_gyr/ig_bat_01J9AMI0001.xml',
            bronzeSha256: 'e'.repeat(64),
            silverUri: 'silver/landis_gyr/ig_bat_01J9AMI0001.parquet',
            status: 'NORMALIZED',
            rawRowCount: 500,
            validRowCount: 497,
            quarantinedRowCount: 3,
          },
        ],
        deliveries: [
          {
            id: 'ig_dlv_01J9DLV0001',
            targetSystem: 'oracle_mdm',
            transport: 'REST',
            status: 'FAILED',
            externalAckId: null,
            httpStatusCode: 503,
            errorCode: 'HTTP_503',
          },
        ],
        gemEntries: [
          {
            externalSystem: 'sap_isu',
            externalId: 'EQ-99881',
            entityType: 'METER_ASSET',
          },
        ],
        traces: [],
      },
    };
  }

  public async getOrphanQualityReport(): Promise<Result<OrphanQualityReport, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<OrphanQualityReport>();
    if (forced) return forced;
    return ok({
      totalOrphanCount: 1,
      checks: [
        {
          checkKey: 'meter_assets_missing_hes_binding',
          label: 'Active Meter Assets without a Head-End System routing binding',
          sourceEntityKey: 'meter_assets',
          targetEntityKey: 'meter_hes_bindings',
          orphanCount: 1,
          sampleKeys: ['M-200'],
        },
      ],
    });
  }

  public async getEntityGroupDetail(
    groupId: string,
    entityType = 'CONSUMER',
  ): Promise<Result<EntityGroupDetail, ApiProblem>> {
    const forced = this.ctx.consumeForcedError<EntityGroupDetail>();
    if (forced) return forced;
    return ok({
      groupId,
      entityType,
      naturalKey: 'CA-100234',
      gemEntries: [
        {
          id: 'ig_gem_sap_1',
          groupId,
          entityType,
          canonicalRowId: 'ig_con_row_sap_1',
          connectionId: 'ig_con_sap_isu',
          externalSystem: 'sap_isu',
          externalEntity: 'Consumer',
          externalId: 'SAP-BP-101',
          naturalKey: 'CA-100234',
          isOrigin: true,
          lifecycleState: 'ACTIVE',
          matchStatus: 'MATCHED',
          syncStatus: 'SYNCED',
          lastOperation: 'UPDATE',
          lastTraceId: 'ig_trc_sync_1',
          lastErrorCode: null,
          lastErrorSummary: null,
          lastSyncedAtUtc: '2026-12-31T10:00:00Z',
          updatedAtUtc: '2026-12-31T10:00:00Z',
        },
        {
          id: 'ig_gem_oms_1',
          groupId,
          entityType,
          canonicalRowId: 'ig_con_row_oms_1',
          connectionId: 'ig_con_oms',
          externalSystem: 'oms',
          externalEntity: 'Customer',
          externalId: 'OMS-CUST-88',
          naturalKey: 'CA-100234',
          isOrigin: false,
          lifecycleState: 'ACTIVE',
          matchStatus: 'MATCHED',
          syncStatus: 'FAILED',
          lastOperation: 'UPDATE',
          lastTraceId: 'ig_trc_sync_1',
          lastErrorCode: 'UPSTREAM_HTTP_503',
          lastErrorSummary: 'OMS returned HTTP 503 during consumer update.',
          lastSyncedAtUtc: null,
          updatedAtUtc: '2026-12-31T10:00:05Z',
        },
      ],
      appRecords: [],
      fieldDiffs: [
        {
          fieldName: 'phone',
          hasDrift: true,
          valuesByConnection: {
            ig_con_sap_isu: '+91-9876543210',
            ig_con_oms: '+91-9111111111',
          },
        },
      ],
    });
  }
}
