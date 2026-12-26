import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';

function buildJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeRepo(fetchImpl: typeof fetch): HttpOpsCockpitRepository {
  const logger = new RecordingLoggerFake();
  const client = new FetchHttpClientAdapter({
    baseUrl: 'https://api.integrena.local',
    fetchImpl,
    logger,
  });
  return new HttpOpsCockpitRepository(client, logger);
}

describe('HttpOpsCockpitRepository Data Explorer & Connection Entities', () => {
  it('parses /api/v1/data entities catalog, schema-driven records, and orphan quality report', async () => {
    const repo = makeRepo(async (input) => {
      const url = String(input);
      if (url.endsWith('/api/v1/data/entities')) {
        return buildJsonResponse({
          entities: [
            {
              entity_key: 'consumers',
              label: 'Consumers',
              canonical_entity_type: 'CONSUMER',
              primary_key: 'account_number',
              storage_tier: 'POSTGRES',
              pii_protected: true,
              total_count: 1,
              columns: [
                { key: 'account_number', label: 'Account Number', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
                { key: 'full_name', label: 'Customer Name', data_type: 'string', pii: true, primary: false, filterable: true, sortable: true, hidden_by_default: false },
              ],
            },
          ],
        });
      }
      if (url.includes('/api/v1/data/entities/consumers/records')) {
        return buildJsonResponse({
          entity_key: 'consumers',
          label: 'Consumers',
          total_count: 1,
          limit: 50,
          offset: 0,
          pii_masked: true,
          columns: [
            { key: 'account_number', label: 'Account Number', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
            { key: 'full_name', label: 'Customer Name', data_type: 'string', pii: true, primary: false, filterable: true, sortable: true, hidden_by_default: false },
          ],
          rows: [{ id: 'ig_cns_1', account_number: 'ACC-1', full_name: 'A*** S***' }],
        });
      }
      return buildJsonResponse({
        total_orphan_count: 1,
        checks: [
          {
            check_key: 'meter_assets_missing_hes_binding',
            label: 'Active Meter Assets without a Head-End System routing binding',
            source_entity_key: 'meter_assets',
            target_entity_key: 'meter_hes_bindings',
            orphan_count: 1,
            sample_keys: ['M-999'],
          },
        ],
      });
    });

    const catRes = await repo.listDataEntities();
    expect(catRes.ok).toBe(true);
    if (catRes.ok) {
      expect(catRes.value[0]?.entityKey).toBe('consumers');
      expect(catRes.value[0]?.piiProtected).toBe(true);
    }

    const recRes = await repo.listDataEntityRecords({ entityKey: 'consumers' });
    expect(recRes.ok).toBe(true);
    if (recRes.ok) {
      expect(recRes.value.piiMasked).toBe(true);
      expect(recRes.value.rows[0]?.['full_name']).toBe('A*** S***');
    }

    const orphanRes = await repo.getOrphanQualityReport();
    expect(orphanRes.ok).toBe(true);
    if (orphanRes.ok) {
      expect(orphanRes.value.totalOrphanCount).toBe(1);
    }
  });

  it('parses /api/v1/data entity record detail with CIM lineage, raw_event, batches, and deliveries', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse({
        entity_key: 'meter_assets',
        record_id: 'ig_mtr_01',
        pii_masked: false,
        columns: [
          { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
        ],
        data: { id: 'ig_mtr_01', meter_serial: 'M-100' },
        lineage: {
          context_items: [
            {
              key: 'service_point_code',
              label: 'Service Point',
              value: 'SP-100',
              target_entity_key: 'service_points',
              target_record_id: 'SP-100',
              search_entity_key: null,
              search_query: null,
            },
            {
              key: 'hes_binding',
              label: 'HES Binding',
              value: 'landis_gyr (lg-west-01)',
              target_entity_key: null,
              target_record_id: null,
              search_entity_key: null,
              search_query: null,
            },
            {
              key: 'feeder_id',
              label: 'Feeder',
              value: 'FDR-7',
              target_entity_key: null,
              target_record_id: null,
              search_entity_key: 'meter_events',
              search_query: 'FDR-7',
            },
          ],
          raw_event: {
            id: 'ig_raw_1',
            source_system: 'sap_isu',
            event_type: 'sync.meter_assets',
            status: 'NORMALIZED',
            payload_sha256: 'a'.repeat(64),
            payload_bytes: 512,
            bronze_uri: null,
            received_at_utc: '2026-12-10T10:00:00Z',
          },
          batches: [
            {
              id: 'ig_bat_1',
              hes_vendor: 'landis_gyr',
              bronze_uri: 'bronze/b1.xml',
              bronze_sha256: 'b'.repeat(64),
              silver_uri: 'silver/b1.parquet',
              status: 'NORMALIZED',
              raw_row_count: 10,
              valid_row_count: 10,
              quarantined_row_count: 0,
            },
          ],
          deliveries: [
            {
              id: 'ig_dlv_1',
              target_system: 'oracle_mdm',
              transport: 'REST',
              status: 'FAILED',
              external_ack_id: null,
              http_status_code: 503,
              error_code: 'HTTP_503',
            },
          ],
          gem_entries: [
            { external_system: 'SAP_ISU', external_id: 'EQ-100', entity_type: 'METER_ASSET' },
          ],
          traces: [
            {
              trace_id: 'trc_1',
              parent_trace_id: null,
              original_trace_id: null,
              correlation_id: 'corr_1',
              status: 'COMPLETED',
              primary_layer: 'SILVER',
              replay_count: 0,
              created_at: '2026-12-10T10:00:00Z',
            },
          ],
        },
      }),
    );

    const res = await repo.getDataEntityRecordDetail('meter_assets', 'M-100');
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value.recordId).toBe('ig_mtr_01');
      expect(res.value.lineage.contextItems.map((i) => i.key)).toEqual([
        'service_point_code',
        'hes_binding',
        'feeder_id',
      ]);
      expect(res.value.lineage.contextItems[0]?.targetEntityKey).toBe('service_points');
      expect(res.value.lineage.contextItems[2]?.searchQuery).toBe('FDR-7');
      expect(res.value.lineage.rawEvent?.id).toBe('ig_raw_1');
      expect(res.value.lineage.gemEntries[0]?.externalId).toBe('EQ-100');
      expect(res.value.lineage.batches[0]?.id).toBe('ig_bat_1');
      expect(res.value.lineage.deliveries[0]?.status).toBe('FAILED');
      expect(res.value.lineage.traces[0]?.traceId).toBe('trc_1');
    }
  });

  it('calls connection-scoped entity records, record detail, and stopEntitySync endpoints', async () => {
    const requestedUrls: string[] = [];
    const repo = makeRepo(async (input) => {
      const url = typeof input === 'string' ? input : input.toString();
      requestedUrls.push(url);
      if (url.endsWith('/records/ig_mtr_01')) {
        return buildJsonResponse({
          entity_key: 'meter_assets',
          record_id: 'ig_mtr_01',
          pii_masked: false,
          columns: [
            { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
          ],
          data: { id: 'ig_mtr_01', meter_serial: 'M-100' },
          lineage: {
            context_items: [
              {
                key: 'service_point_code',
                label: 'Service Point',
                value: 'SP-100',
                target_entity_key: 'service_points',
                target_record_id: 'SP-100',
                search_entity_key: null,
                search_query: null,
              },
            ],
            raw_event: null,
            batches: [],
            deliveries: [],
            gem_entries: [],
            traces: [],
          },
        });
      }
      if (url.endsWith('/stop')) {
        return buildJsonResponse({
          entity: {
            id: 'ig_ent_1',
            connection_id: 'ig_con_1',
            source_entity_name: 'MeterAssets',
            canonical_entity_type: 'METER_ASSET',
            is_enabled: true,
            sync_mode: 'MANUAL',
            sync_strategy: 'INCREMENTAL',
            sync_from: 'ALL',
            sync_from_at_utc: null,
            schedule_interval: null,
            temporal_schedule_id: null,
            checkpoint_cursor: null,
            last_synced_at_utc: null,
            last_sync_status: null,
            total_records_synced: 0,
            entity_schema: {},
            created_at_utc: '2026-12-15T09:00:00Z',
            updated_at_utc: '2026-12-15T10:00:00Z',
          },
          canceled_run_ids: ['ig_run_1'],
          schedule_cleared: true,
        });
      }
      return buildJsonResponse({
        entity_key: 'meter_assets',
        label: 'Meter Assets',
        total_count: 1,
        limit: 50,
        offset: 0,
        pii_masked: false,
        columns: [
          { key: 'meter_serial', label: 'Meter Serial', data_type: 'string', primary: true, pii: false, filterable: true, sortable: true, hidden_by_default: false },
        ],
        rows: [{ id: 'ig_mtr_01', meter_serial: 'M-100' }],
      });
    });

    const listRes = await repo.listConnectionEntityRecords({
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      query: 'M-100',
    });
    expect(listRes.ok).toBe(true);
    expect(requestedUrls[0]).toContain(
      '/api/v1/connections/ig_con_1/entities/ig_ent_1/records?q=M-100',
    );

    const detailRes = await repo.getConnectionEntityRecordDetail('ig_con_1', 'ig_ent_1', 'ig_mtr_01');
    expect(detailRes.ok).toBe(true);
    expect(requestedUrls[1]).toBe(
      'https://api.integrena.local/api/v1/connections/ig_con_1/entities/ig_ent_1/records/ig_mtr_01',
    );

    const stopRes = await repo.stopEntitySync('ig_con_1', 'ig_ent_1', true);
    expect(stopRes.ok).toBe(true);
    expect(requestedUrls[2]).toBe(
      'https://api.integrena.local/api/v1/connections/ig_con_1/entities/ig_ent_1/stop',
    );
    expect(requestedUrls).toHaveLength(3);
    if (stopRes.ok) {
      expect(stopRes.value.canceledRunIds).toEqual(['ig_run_1']);
      expect(stopRes.value.scheduleCleared).toBe(true);
    }
  });

  it('parses generic record detail responses when lineage is empty object', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse({
        entity_key: 'obis_codes',
        record_id: '1-0:1.8.0',
        pii_masked: false,
        columns: [
          {
            key: 'obis_code',
            label: 'OBIS Code',
            data_type: 'string',
            primary: true,
            pii: false,
            filterable: true,
            sortable: true,
            hidden_by_default: false,
          },
        ],
        data: { obis_code: '1-0:1.8.0', description: 'Active energy import (+A)' },
        lineage: {},
      }),
    );

    const res = await repo.getDataEntityRecordDetail('obis_codes', '1-0:1.8.0');
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value.recordId).toBe('1-0:1.8.0');
      expect(res.value.lineage.contextItems).toEqual([]);
      expect(res.value.lineage.rawEvent).toBeNull();
      expect(res.value.lineage.batches).toEqual([]);
      expect(res.value.lineage.deliveries).toEqual([]);
      expect(res.value.lineage.gemEntries).toEqual([]);
      expect(res.value.lineage.traces).toEqual([]);
    }
  });
});
