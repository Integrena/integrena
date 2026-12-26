import { FetchHttpClientAdapter } from '@integrena/ui/network';
import { RecordingLoggerFake } from '@integrena/ui/testing';
import { describe, expect, it } from 'vitest';
import { HttpOpsCockpitRepository } from '../adapters/http';
import { ReplayStage, ReplayStatus, ReplayTargetType } from '../domain';

function buildJsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function makeRepo(
  fetchImpl: typeof fetch,
  opts?: { readonly token?: string; readonly orgUnitId?: string },
): HttpOpsCockpitRepository {
  const logger = new RecordingLoggerFake();
  const client = new FetchHttpClientAdapter({
    baseUrl: 'https://api.integrena.local',
    getToken: opts?.token ? () => opts.token! : undefined,
    getOrgUnitId: opts?.orgUnitId ? () => opts.orgUnitId! : undefined,
    fetchImpl,
    logger,
  });
  return new HttpOpsCockpitRepository(client, logger);
}

describe('HttpOpsCockpitRepository Operations & Deliveries', () => {
  it('injects X-Org-Unit-Id header and maps snake_case health overview DTO', async () => {
    const captured: { url: string; headers: Headers | null } = { url: '', headers: null };
    const repo = makeRepo(
      async (input, init) => {
        captured.url = String(input);
        captured.headers = new Headers(init?.headers);
        return buildJsonResponse({
          utility_id: 'acme-grid',
          env: 'prod',
          interval_completeness_pct: 99.85,
          raw_rows_24h: 1000,
          valid_rows_24h: 998,
          quarantined_rows_24h: 2,
          duplicate_rows_24h: 0,
          active_extraction_jobs: 1,
          open_meter_events: 0,
          escalated_meter_events: 0,
          failed_deliveries_24h: 0,
          computed_at_utc: '2026-12-08T12:00:00Z',
        });
      },
      { token: 'jwt-token-123', orgUnitId: 'div_north' },
    );

    const result = await repo.getHealthOverview();
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.value.cellId).toBe('acme-grid');
      expect(result.value.intervalCompletenessPct).toBe(99.85);
      expect(result.value.rawRows24h).toBe(1000);
    }
    expect(captured.url).toBe('https://api.integrena.local/api/v1/health/overview');
    expect(captured.headers?.get('Authorization')).toBe('Bearer jwt-token-123');
    expect(captured.headers?.get('X-Org-Unit-Id')).toBe('div_north');
  });

  it('returns SCHEMA_DRIFT ApiProblem when backend payload violates Zod wire contract', async () => {
    const repo = makeRepo(async () => buildJsonResponse({ utility_id: 'acme-grid' }));
    const result = await repo.getHealthOverview();
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.code).toBe('SCHEMA_DRIFT');
    }
  });

  it('preserves FastAPI structured detail code, message, and remediation_hint on error', async () => {
    const repo = makeRepo(async () =>
      buildJsonResponse(
        {
          detail: {
            code: 'AUTHZ_UNAVAILABLE',
            message: 'Local PDP authorization runtime is unreachable.',
            remediation_hint: 'Check PostgreSQL PDP connectivity before retrying.',
          },
        },
        503,
      ),
    );

    const result = await repo.listPipelines();
    expect(result.ok).toBe(false);
    if (!result.ok) {
      expect(result.error.status).toBe(503);
      expect(result.error.serverCode).toBe('AUTHZ_UNAVAILABLE');
      expect(result.error.message).toContain('Local PDP');
      expect(result.error.remediationHint).toContain('PostgreSQL PDP');
    }
  });

  it('forwards Idempotency-Key header when executing surgical replay', async () => {
    const captured: { headers: Headers | null } = { headers: null };
    const repo = makeRepo(async (_input, init) => {
      captured.headers = new Headers(init?.headers);
      return buildJsonResponse({
        replay_id: 'ig_rpl_1',
        trace_id: 'ig_trc_1',
        target_stage: ReplayStage.STAGE_3_SILVER_EGRESS,
        target_type: ReplayTargetType.RECORD,
        target_id: 'ig_dlv_1',
        status: ReplayStatus.INITIATED,
        initiated_at_utc: '2026-12-08T12:00:00Z',
        audit_log_id: 'ig_aud_1',
        was_idempotency_hit: false,
      });
    });

    const res = await repo.executeReplay({
      targetStage: ReplayStage.STAGE_3_SILVER_EGRESS,
      targetType: ReplayTargetType.RECORD,
      targetId: 'ig_dlv_1',
      reason: 'INC-101: MDM recovered',
      idempotencyKey: 'idem-inc-101',
    });

    expect(res.ok).toBe(true);
    expect(captured.headers?.get('Idempotency-Key')).toBe('idem-inc-101');
  });
});
