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

describe('HttpOpsCockpitRepository Workflows & Schedules', () => {
  it('encodes slash-delimited workflow IDs per path segment without emitting %2F', async () => {
    const capturedUrls: string[] = [];
    const repo = makeRepo(async (input) => {
      capturedUrls.push(String(input));
      return buildJsonResponse({
        summary: {
          workflow_id: 'sync/sap/meter:001',
          run_id: 'run-1',
          workflow_type: 'platform.ConnectionEntitySyncWorkflow',
          status: 'COMPLETED',
          task_queue: 'default',
          start_time_utc: '2026-12-11T10:00:00Z',
          close_time_utc: '2026-12-11T10:00:05Z',
          execution_duration_ms: 5000,
          history_length: 12,
        },
        steps: [],
        history_truncated: false,
        total_history_length: 12,
      });
    });

    const res = await repo.getWorkflowDetail('sync/sap/meter:001');
    expect(res.ok).toBe(true);
    expect(capturedUrls[0]).toBe(
      'https://api.integrena.local/api/v1/workflows/sync/sap/meter%3A001',
    );
  });

  it('parses HTTP 202 schedule trigger response', async () => {
    const captured: { url: string; method: string } = { url: '', method: '' };
    const repo = makeRepo(async (input, init) => {
      captured.url = String(input);
      captured.method = init?.method ?? 'GET';
      return buildJsonResponse(
        {
          status: 'TRIGGERED',
          resource_id: 'sched/meters/15m',
          audit_log_id: 'ig_aud_sched_1',
        },
        202,
      );
    });

    const res = await repo.triggerSchedule('sched/meters/15m');
    expect(res.ok).toBe(true);
    expect(captured.method).toBe('POST');
    expect(captured.url).toBe(
      'https://api.integrena.local/api/v1/workflows/schedules/sched/meters/15m/trigger',
    );
  });

  it('maps listWorkflowCatalog and getWorkflowDetail displayName fields', async () => {
    const requestedUrls: string[] = [];
    const repo = makeRepo(async (input) => {
      const url = String(input);
      requestedUrls.push(url);
      if (url.endsWith('/api/v1/workflows/catalog')) {
        return buildJsonResponse({
          items: [
            {
              workflow_type: 'energy.OutageEscalationSweepWorkflow',
              display_name: 'Overdue Outage Escalation',
              tags: ['outage'],
              trigger_kinds: ['SCHEDULED'],
              task_queue: 'critical',
              description: 'Escalates overdue open outages.',
            },
          ],
        });
      }
      return buildJsonResponse({
        summary: {
          workflow_id: 'outage-esc:FDR-9',
          run_id: 'run-9',
          workflow_type: 'energy.OutageEscalationSweepWorkflow',
          display_name: 'Overdue Outage Escalation',
          status: 'COMPLETED',
          task_queue: 'critical',
          start_time_utc: '2026-12-15T10:00:00Z',
          close_time_utc: '2026-12-15T10:00:02Z',
          execution_duration_ms: 2000,
          history_length: 8,
        },
        steps: [],
        history_truncated: false,
        total_history_length: 8,
        correlation_id: 'batch-9',
        raw_event: null,
        deliveries: [],
        batch_records: [],
        batch_records_total: 250,
        traces: [
          {
            trace_id: 'ig_trc_9',
            parent_trace_id: null,
            original_trace_id: 'ig_trc_9',
            correlation_id: 'batch-9',
            status: 'COMPLETED',
            primary_layer: 'trace',
            replay_count: 0,
            created_at: '2026-12-15T10:00:00Z',
          },
        ],
      });
    });

    const catRes = await repo.listWorkflowCatalog();
    expect(catRes.ok).toBe(true);
    if (catRes.ok) {
      expect(catRes.value[0]?.displayName).toBe('Overdue Outage Escalation');
    }

    const wfRes = await repo.getWorkflowDetail('outage-esc:FDR-9');
    expect(wfRes.ok).toBe(true);
    if (wfRes.ok) {
      expect(wfRes.value.summary.displayName).toBe('Overdue Outage Escalation');
      expect(wfRes.value.batchRecordsTotal).toBe(250);
      expect(wfRes.value.traces?.[0]?.traceId).toBe('ig_trc_9');
    }
    expect(requestedUrls).toEqual([
      'https://api.integrena.local/api/v1/workflows/catalog',
      'https://api.integrena.local/api/v1/workflows/outage-esc%3AFDR-9',
    ]);
  });

  it('maps records_summary and pipeline_summary fields on workflow detail responses', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse({
        summary: {
          workflow_id: 'sync:sap:service-orders:1',
          run_id: 'run-so-1',
          workflow_type: 'platform.ConnectionEntitySyncWorkflow',
          display_name: 'SAP IS-U → ServiceOrders',
          status: 'COMPLETED',
          task_queue: 'default',
          start_time_utc: '2026-12-29T10:00:00Z',
          close_time_utc: '2026-12-29T10:00:01Z',
          execution_duration_ms: 410,
          history_length: 12,
          records_summary: 'No new data',
        },
        steps: [],
        history_truncated: false,
        total_history_length: 12,
        pipeline_summary: {
          stages_shape: 'INBOUND_PROCESS',
          headline: 'No new data fetched — source returned 0 changes since the previous sync.',
          records_fetched: 0,
          records_processed: 0,
          records_quarantined: 0,
          records_delivered: 0,
          stages: [
            {
              stage_id: 'inbound',
              label: 'Inbound',
              outcome: 'NO_NEW_DATA',
              headline: 'No new data fetched',
              detail: 'Polled source successfully.',
              record_count: 0,
            },
            {
              stage_id: 'workflow',
              label: 'Process',
              outcome: 'NO_NEW_DATA',
              headline: 'Up to date · 0 processed',
              detail: null,
              record_count: 0,
            },
          ],
        },
      }),
    );

    const res = await repo.getWorkflowDetail('sync:sap:service-orders:1');
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.value.summary.recordsSummary).toBe('No new data');
      expect(res.value.pipelineSummary?.stagesShape).toBe('INBOUND_PROCESS');
      expect(res.value.pipelineSummary?.stages).toHaveLength(2);
      expect(res.value.pipelineSummary?.stages[0]?.outcome).toBe('NO_NEW_DATA');
    }
  });
});
