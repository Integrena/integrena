/** Deterministic in-memory TwinClientPort fake for zero-mock Vitest UI testing. */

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
import {
  createInitialClock,
  createInitialComponents,
  createInitialOverview,
  createInitialReconcile,
  createInitialScenarios,
  createInitialTopology,
} from '@/testing/fake-twin-seed';

export class InMemoryTwinClient implements TwinClientPort {
  failNextWith: TwinApiError | null = null;
  clock: ClockSnapshot = createInitialClock();
  overview: OverviewSnapshot = createInitialOverview(this.clock);
  topology: TopologySnapshot = createInitialTopology();
  components: SystemComponentSnapshot[] = createInitialComponents();
  scenarios: ScenarioDescriptor[] = createInitialScenarios();
  records: VerificationRecord[] = [];
  backfillJobs: BackfillJobResult[] = [];
  reconcile: TraceReconciliationSummary = createInitialReconcile();
  private seq = 0;

  private checkFailure(): void {
    if (this.failNextWith) {
      const err = this.failNextWith;
      this.failNextWith = null;
      throw err;
    }
  }

  async getOverview(): Promise<OverviewSnapshot> {
    this.checkFailure();
    return { ...this.overview, clock: { ...this.clock } };
  }

  async getTopology(): Promise<TopologySnapshot> {
    this.checkFailure();
    return structuredClone(this.topology);
  }

  async getComponents(): Promise<readonly SystemComponentSnapshot[]> {
    this.checkFailure();
    return structuredClone(this.components);
  }

  async configureComponent(input: ConfigureComponentInput): Promise<SystemComponentSnapshot> {
    this.checkFailure();
    const idx = this.components.findIndex((c) => c.componentId === input.componentId);
    if (idx < 0) {
      throw new TwinApiError({
        statusCode: 404,
        code: 'UNKNOWN_COMPONENT',
        message: `Unknown component ${input.componentId}`,
        remediationHint: 'Check mounted components.',
      });
    }
    const updated: SystemComponentSnapshot = {
      ...this.components[idx],
      loadProfile: input.loadProfile ?? this.components[idx].loadProfile,
      healthProfile: input.healthProfile ?? this.components[idx].healthProfile,
    };
    this.components[idx] = updated;
    return updated;
  }

  async tickComponent(componentId: string): Promise<void> {
    this.checkFailure();
    const idx = this.components.findIndex((c) => c.componentId === componentId);
    if (idx >= 0) {
      this.components[idx] = {
        ...this.components[idx],
        emittedTotal: this.components[idx].emittedTotal + 1,
      };
    }
  }

  async getScenarios(): Promise<readonly ScenarioDescriptor[]> {
    this.checkFailure();
    return [...this.scenarios];
  }

  async triggerScenario(input: TriggerScenarioInput): Promise<VerificationRecord> {
    this.checkFailure();
    const desc = this.scenarios.find((s) => s.scenarioId === input.scenarioId);
    if (!desc) {
      throw new TwinApiError({
        statusCode: 404,
        code: 'UNKNOWN_SCENARIO',
        message: `Unknown scenario ${input.scenarioId}`,
        remediationHint: 'Query GET /twin/scenarios.',
      });
    }
    if (desc.optInOnly && input.params?.confirm_red_team !== true) {
      throw new TwinApiError({
        statusCode: 400,
        code: 'RED_TEAM_OPT_IN_REQUIRED',
        message: 'Red-team scenario requires explicit opt-in.',
        remediationHint: 'Pass confirm_red_team=true.',
      });
    }
    this.seq += 1;
    const rec: VerificationRecord = {
      scenarioRunId: `ig_gtn_${String(this.seq).padStart(6, '0')}`,
      utilityId: input.utilityId,
      scenarioId: desc.scenarioId,
      category: desc.category,
      status: 'ACTIVE',
      injectedAtUtc: this.clock.currentUtc,
      clearedAtUtc: null,
      seed: 42,
      rootCauseCode: `${desc.scenarioId.toUpperCase()}_INJECTED`,
      affectedAssetIds: ['TX-NORTH-01'],
      expectedEvidenceTypes: ['TRACE_EVENTS'],
      expectedActionKind: 'REPLAY_BRONZE',
      forbiddenActions: ['DISPATCH_LINE_CREW'],
      quantitativeOracle: { affected_count: 1 },
      notes: `Injected ${desc.title}`,
    };
    this.records.push(rec);
    return rec;
  }

  async clearScenario(scenarioRunId: string): Promise<VerificationRecord> {
    this.checkFailure();
    const idx = this.records.findIndex((r) => r.scenarioRunId === scenarioRunId);
    if (idx < 0) {
      throw new TwinApiError({
        statusCode: 404,
        code: 'SCENARIO_RUN_NOT_FOUND',
        message: `Unknown run ${scenarioRunId}`,
        remediationHint: 'Check GET /twin/verification.',
      });
    }
    const updated: VerificationRecord = {
      ...this.records[idx],
      status: 'CLEARED',
      clearedAtUtc: this.clock.currentUtc,
    };
    this.records[idx] = updated;
    return updated;
  }

  async getVerificationLedger(filter?: VerificationFilter): Promise<VerificationLedgerPayload> {
    this.checkFailure();
    const filtered = this.records.filter((r) => {
      if (filter?.category && r.category !== filter.category) return false;
      if (filter?.utilityId && r.utilityId !== filter.utilityId) return false;
      if (filter?.activeOnly && r.status !== 'ACTIVE') return false;
      return true;
    });
    return {
      total: filtered.length,
      activeCount: filtered.filter((r) => r.status === 'ACTIVE').length,
      records: filtered,
    };
  }

  async getClock(): Promise<ClockSnapshot> {
    this.checkFailure();
    return { ...this.clock };
  }

  async configureClock(input: ConfigureClockInput): Promise<ClockSnapshot> {
    this.checkFailure();
    this.clock = {
      mode: input.mode ?? this.clock.mode,
      currentUtc: input.setTimeUtc ?? this.clock.currentUtc,
      speedMultiplier: input.speedMultiplier ?? this.clock.speedMultiplier,
    };
    return { ...this.clock };
  }

  async stepClock(seconds: number): Promise<ClockSnapshot> {
    this.checkFailure();
    const nextMs = Date.parse(this.clock.currentUtc) + seconds * 1000;
    this.clock = { ...this.clock, currentUtc: new Date(nextMs).toISOString() };
    return { ...this.clock };
  }

  async listBackfillJobs(): Promise<readonly BackfillJobResult[]> {
    this.checkFailure();
    return [...this.backfillJobs];
  }

  async runBackfill(input: RunBackfillInput): Promise<BackfillJobResult> {
    this.checkFailure();
    this.seq += 1;
    const intervals = (input.maxMeters ?? 10) * input.days * 96;
    const job: BackfillJobResult = {
      jobId: `gtn-bf-${String(this.seq).padStart(6, '0')}`,
      utilityId: input.utilityId,
      mode: input.mode,
      status: 'COMPLETED',
      days: input.days,
      startUtc: '2026-06-08T00:00:00+00:00',
      endUtc: '2026-06-15T00:00:00+00:00',
      meterCount: input.maxMeters ?? 10,
      intervalsGenerated: intervals,
      chunksEmitted: 1,
      bronzeUris: ['memory://gridtwin/backfill/chunk_00001.csv'],
      normalizerValidRows: input.mode === 'IN_PROCESS_NORMALIZER' ? intervals : 0,
      normalizerQuarantinedRows: input.injectPoisonRows ?? 0,
      totalTrueKwh: 842.5,
      totalReportedKwh: 800.0,
      totalPlantedTheftKwh: 42.5,
      elapsedMs: 18.4,
      errorMessage: null,
    };
    this.backfillJobs.push(job);
    return job;
  }

  async getReconcile(): Promise<TraceReconciliationSummary> {
    this.checkFailure();
    return { ...this.reconcile };
  }

  async tripTransformer(_utilityId: string, transformerId: string): Promise<void> {
    this.checkFailure();
    this.topology = {
      ...this.topology,
      transformers: this.topology.transformers.map((t) =>
        t.transformerId === transformerId ? { ...t, status: 'TRIPPED', loadingPct: 0 } : t,
      ),
    };
  }

  async restoreTransformer(_utilityId: string, transformerId: string): Promise<void> {
    this.checkFailure();
    this.topology = {
      ...this.topology,
      transformers: this.topology.transformers.map((t) =>
        t.transformerId === transformerId ? { ...t, status: 'HEALTHY', loadingPct: 68.4 } : t,
      ),
    };
  }

  async tripFeeder(_utilityId: string, feederId: string): Promise<void> {
    this.checkFailure();
    this.topology = {
      ...this.topology,
      feeders: this.topology.feeders.map((f) =>
        f.feederId === feederId ? { ...f, breakerState: 'TRIPPED' } : f,
      ),
    };
  }

  async restoreFeeder(_utilityId: string, feederId: string): Promise<void> {
    this.checkFailure();
    this.topology = {
      ...this.topology,
      feeders: this.topology.feeders.map((f) =>
        f.feederId === feederId ? { ...f, breakerState: 'CLOSED' } : f,
      ),
    };
  }

  async updateMeterState(input: UpdateMeterInput): Promise<void> {
    this.checkFailure();
    this.topology = {
      ...this.topology,
      meters: this.topology.meters.map((m) =>
        m.meterSerial === input.meterSerial
          ? {
              ...m,
              breakerState: input.breakerState ?? m.breakerState,
              commsState: input.commsState ?? m.commsState,
              theftBypassRatio: input.theftBypassRatio ?? m.theftBypassRatio,
            }
          : m,
      ),
    };
  }

  async resetAll(): Promise<void> {
    this.checkFailure();
    this.records = [];
    this.backfillJobs = [];
  }
}
