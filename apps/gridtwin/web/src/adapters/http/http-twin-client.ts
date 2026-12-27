/** Typed fetch HTTP adapter implementing TwinClientPort against GridTwin /twin/* endpoints. */

import { z } from 'zod';
import {
  mapBackfillJob,
  mapClock,
  mapComponent,
  mapVerificationRecord,
  mapOverview,
  mapReconcile,
  mapScenario,
  mapTopology,
} from '@/adapters/http/twin-mappers';
import {
  apiErrorWireSchema,
  backfillJobsListWireSchema,
  backfillJobWireSchema,
  clockSnapshotWireSchema,
  componentsListWireSchema,
  componentWireSchema,
  verificationLedgerWireSchema,
  verificationRecordWireSchema,
  overviewWireSchema,
  reconcileWireSchema,
  scenariosListWireSchema,
  topologyWireSchema,
} from '@/adapters/http/twin-schemas';
import type {
  BackfillJobResult,
  ClockSnapshot,
  VerificationLedgerPayload,
  VerificationRecord,
  OverviewSnapshot,
  ScenarioDescriptor,
  SystemComponentSnapshot,
  TopologySnapshot,
  TraceReconciliationSummary,
} from '@/domain/twin-models';
import {
  type ConfigureClockInput,
  type ConfigureComponentInput,
  type VerificationFilter,
  type RunBackfillInput,
  type TriggerScenarioInput,
  TwinApiError,
  type TwinClientPort,
  type UpdateMeterInput,
} from '@/ports/twin-client';

const DEFAULT_TIMEOUT_MS = 30_000;
const BACKFILL_TIMEOUT_MS = 120_000;

export class HttpTwinClient implements TwinClientPort {
  private readonly baseUrl: string;
  private readonly getAdminToken: () => string;

  constructor(options?: { baseUrl?: string; getAdminToken?: () => string }) {
    this.baseUrl = (options?.baseUrl ?? '/twin').replace(/\/+$/, '');
    this.getAdminToken = options?.getAdminToken ?? (() => '');
  }

  private async requestJson<T>(
    path: string,
    schema: z.ZodType<T>,
    init?: { method?: string; body?: unknown; timeoutMs?: number },
  ): Promise<T> {
    const headers: Record<string, string> = { Accept: 'application/json' };
    if (init?.body !== undefined) headers['Content-Type'] = 'application/json';
    const token = this.getAdminToken().trim();
    if (token) headers.Authorization = `Bearer ${token}`;
    const timeoutMs = init?.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const signal =
      typeof AbortSignal !== 'undefined' && typeof AbortSignal.timeout === 'function'
        ? AbortSignal.timeout(timeoutMs)
        : undefined;

    let response: Response;
    try {
      response = await fetch(`${this.baseUrl}${path}`, {
        method: init?.method ?? 'GET',
        headers,
        body: init?.body !== undefined ? JSON.stringify(init.body) : undefined,
        signal,
      });
    } catch (err) {
      const isTimeout = err instanceof DOMException && err.name === 'TimeoutError';
      throw new TwinApiError({
        statusCode: 0,
        code: isTimeout ? 'GRIDTWIN_REQUEST_TIMEOUT' : 'GRIDTWIN_UNREACHABLE',
        message: isTimeout
          ? `GridTwin request to ${path} timed out after ${Math.round(timeoutMs / 1000)}s.`
          : err instanceof Error
            ? err.message
            : 'Network error reaching GridTwin API.',
        remediationHint: isTimeout
          ? 'Reduce backfill window or inspect GridTwin backend load.'
          : 'Verify GridTwin backend is running on http://127.0.0.1:9100 (pnpm dev).',
      });
    }

    const rawText = await response.text();
    let parsedJson: unknown = {};
    if (rawText.trim()) {
      try {
        parsedJson = JSON.parse(rawText);
      } catch {
        throw new TwinApiError({
          statusCode: response.status,
          code: 'INVALID_JSON_RESPONSE',
          message: `GridTwin returned non-JSON response (HTTP ${response.status}).`,
          remediationHint: 'Check GridTwin server logs for unhandled errors.',
        });
      }
    }

    if (!response.ok) {
      const parsedErr = apiErrorWireSchema.safeParse(parsedJson);
      const errData = parsedErr.success ? parsedErr.data : {};
      throw new TwinApiError({
        statusCode: response.status,
        code: errData.error ?? `HTTP_${response.status}`,
        message: errData.message ?? `GridTwin request failed with HTTP ${response.status}.`,
        remediationHint:
          errData.remediation_hint ??
          (response.status === 401
            ? 'Configure GRIDTWIN_ADMIN_TOKEN in the Studio header Admin Auth button.'
            : 'Inspect input parameters and retry.'),
      });
    }

    return schema.parse(parsedJson);
  }

  private async requestVoid(
    path: string,
    init?: { method?: string; body?: unknown },
  ): Promise<void> {
    await this.requestJson(path, z.unknown(), init);
  }

  async getOverview(utilityId: string): Promise<OverviewSnapshot> {
    const q = encodeURIComponent(utilityId);
    return mapOverview(await this.requestJson(`/overview?utility_id=${q}`, overviewWireSchema));
  }

  async getTopology(utilityId: string, limitMeters = 50): Promise<TopologySnapshot> {
    const q = encodeURIComponent(utilityId);
    return mapTopology(
      await this.requestJson(
        `/topology?utility_id=${q}&limit_meters=${limitMeters}`,
        topologyWireSchema,
      ),
    );
  }

  async getComponents(): Promise<readonly SystemComponentSnapshot[]> {
    const w = await this.requestJson('/components', componentsListWireSchema);
    return w.components.map(mapComponent);
  }

  async configureComponent(input: ConfigureComponentInput): Promise<SystemComponentSnapshot> {
    const body: Record<string, string> = {};
    if (input.loadProfile) body.load_profile = input.loadProfile;
    if (input.healthProfile) body.health_profile = input.healthProfile;
    const w = await this.requestJson(
      `/components/${encodeURIComponent(input.componentId)}`,
      componentWireSchema,
      { method: 'PATCH', body },
    );
    return mapComponent(w);
  }

  async tickComponent(componentId: string): Promise<void> {
    await this.requestVoid(`/components/${encodeURIComponent(componentId)}/tick`, {
      method: 'POST',
    });
  }

  async getScenarios(): Promise<readonly ScenarioDescriptor[]> {
    const w = await this.requestJson('/scenarios', scenariosListWireSchema);
    return w.scenarios.map(mapScenario);
  }

  async triggerScenario(input: TriggerScenarioInput): Promise<VerificationRecord> {
    const w = await this.requestJson(
      `/scenarios/${encodeURIComponent(input.scenarioId)}/trigger`,
      verificationRecordWireSchema,
      { method: 'POST', body: { utility_id: input.utilityId, params: input.params ?? {} } },
    );
    return mapVerificationRecord(w);
  }

  async clearScenario(scenarioRunId: string): Promise<VerificationRecord> {
    const w = await this.requestJson(
      `/scenarios/${encodeURIComponent(scenarioRunId)}/clear`,
      verificationRecordWireSchema,
      { method: 'POST' },
    );
    return mapVerificationRecord(w);
  }

  async getVerificationLedger(filter?: VerificationFilter): Promise<VerificationLedgerPayload> {
    const params = new URLSearchParams();
    if (filter?.category) params.set('category', filter.category);
    if (filter?.utilityId) params.set('utility_id', filter.utilityId);
    if (filter?.activeOnly) params.set('active_only', 'true');
    const qs = params.toString();
    const w = await this.requestJson(
      `/verification${qs ? `?${qs}` : ''}`,
      verificationLedgerWireSchema,
    );
    return { total: w.total, activeCount: w.active_count, records: w.records.map(mapVerificationRecord) };
  }

  async getClock(): Promise<ClockSnapshot> {
    return mapClock(await this.requestJson('/clock', clockSnapshotWireSchema));
  }

  async configureClock(input: ConfigureClockInput): Promise<ClockSnapshot> {
    const body: Record<string, unknown> = {};
    if (input.mode !== undefined) body.mode = input.mode;
    if (input.speedMultiplier !== undefined) body.speed_multiplier = input.speedMultiplier;
    if (input.setTimeUtc !== undefined) body.set_time_utc = input.setTimeUtc;
    return mapClock(await this.requestJson('/clock', clockSnapshotWireSchema, { method: 'PATCH', body }));
  }

  async stepClock(seconds: number): Promise<ClockSnapshot> {
    return mapClock(
      await this.requestJson('/clock/step', clockSnapshotWireSchema, {
        method: 'POST',
        body: { seconds },
      }),
    );
  }

  async listBackfillJobs(): Promise<readonly BackfillJobResult[]> {
    const w = await this.requestJson('/backfill', backfillJobsListWireSchema);
    return w.jobs.map(mapBackfillJob);
  }

  async runBackfill(input: RunBackfillInput): Promise<BackfillJobResult> {
    const w = await this.requestJson('/backfill', backfillJobWireSchema, {
      method: 'POST',
      timeoutMs: BACKFILL_TIMEOUT_MS,
      body: {
        utility_id: input.utilityId,
        mode: input.mode,
        days: input.days,
        interval_minutes: input.intervalMinutes,
        chunk_rows: input.chunkRows,
        max_meters: input.maxMeters ?? null,
        include_late_arrivals: input.includeLateArrivals ?? false,
        inject_poison_rows: input.injectPoisonRows ?? 0,
      },
    });
    return mapBackfillJob(w);
  }

  async getReconcile(): Promise<TraceReconciliationSummary> {
    return mapReconcile(await this.requestJson('/reconcile', reconcileWireSchema));
  }

  async tripTransformer(utilityId: string, transformerId: string): Promise<void> {
    await this.requestVoid(
      `/topology/transformers/${encodeURIComponent(transformerId)}/trip?utility_id=${encodeURIComponent(utilityId)}`,
      { method: 'POST' },
    );
  }

  async restoreTransformer(utilityId: string, transformerId: string): Promise<void> {
    await this.requestVoid(
      `/topology/transformers/${encodeURIComponent(transformerId)}/restore?utility_id=${encodeURIComponent(utilityId)}`,
      { method: 'POST' },
    );
  }

  async tripFeeder(utilityId: string, feederId: string): Promise<void> {
    await this.requestVoid(
      `/topology/feeders/${encodeURIComponent(feederId)}/trip?utility_id=${encodeURIComponent(utilityId)}`,
      { method: 'POST' },
    );
  }

  async restoreFeeder(utilityId: string, feederId: string): Promise<void> {
    await this.requestVoid(
      `/topology/feeders/${encodeURIComponent(feederId)}/restore?utility_id=${encodeURIComponent(utilityId)}`,
      { method: 'POST' },
    );
  }

  async updateMeterState(input: UpdateMeterInput): Promise<void> {
    const body: Record<string, unknown> = {};
    if (input.breakerState !== undefined) body.breaker_state = input.breakerState;
    if (input.commsState !== undefined) body.comms_state = input.commsState;
    if (input.theftBypassRatio !== undefined) body.theft_bypass_ratio = input.theftBypassRatio;
    await this.requestVoid(
      `/topology/meters/${encodeURIComponent(input.meterSerial)}/state?utility_id=${encodeURIComponent(input.utilityId)}`,
      { method: 'POST', body },
    );
  }

  async resetAll(): Promise<void> {
    await this.requestVoid('/reset', { method: 'POST' });
  }
}
