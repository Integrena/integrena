/** Hexagonal outbound port for GridTwin Control Plane (/twin/*) operations. */

import type {
  BackfillJobResult,
  BackfillMode,
  ClockMode,
  ClockSnapshot,
  CommsState,
  VerificationLedgerPayload,
  VerificationRecord,
  HealthProfile,
  LoadProfile,
  MeterBreakerState,
  OverviewSnapshot,
  ScenarioCategory,
  ScenarioDescriptor,
  SystemComponentSnapshot,
  TopologySnapshot,
  TraceReconciliationSummary,
} from '@/domain/twin-models';

export class TwinApiError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly remediationHint: string;

  constructor(options: {
    statusCode: number;
    code: string;
    message: string;
    remediationHint: string;
  }) {
    super(options.message);
    this.name = 'TwinApiError';
    this.statusCode = options.statusCode;
    this.code = options.code;
    this.remediationHint = options.remediationHint;
  }
}

export function formatTwinError(err: unknown): string {
  if (err instanceof TwinApiError) {
    return `${err.code}: ${err.message} (${err.remediationHint})`;
  }
  return err instanceof Error ? err.message : 'Unexpected GridTwin error.';
}

export function describeTwinError(err: unknown): {
  readonly message: string;
  readonly remediationHint: string;
} {
  if (err instanceof TwinApiError) {
    return {
      message: `${err.code}: ${err.message}`,
      remediationHint: err.remediationHint,
    };
  }
  return {
    message: err instanceof Error ? err.message : 'Unexpected error communicating with GridTwin.',
    remediationHint: 'Confirm GridTwin is running on http://127.0.0.1:9100 and retry.',
  };
}

export interface UpdateMeterInput {
  readonly utilityId: string;
  readonly meterSerial: string;
  readonly breakerState?: MeterBreakerState;
  readonly commsState?: CommsState;
  readonly theftBypassRatio?: number;
}

export interface ConfigureComponentInput {
  readonly componentId: string;
  readonly loadProfile?: LoadProfile;
  readonly healthProfile?: HealthProfile;
}

export interface TriggerScenarioInput {
  readonly scenarioId: string;
  readonly utilityId: string;
  readonly params?: Readonly<Record<string, unknown>>;
}

export interface ConfigureClockInput {
  readonly mode?: ClockMode;
  readonly speedMultiplier?: number;
  readonly setTimeUtc?: string;
}

export interface RunBackfillInput {
  readonly utilityId: string;
  readonly mode: BackfillMode;
  readonly days: number;
  readonly intervalMinutes: number;
  readonly chunkRows: number;
  readonly maxMeters?: number;
  readonly includeLateArrivals?: boolean;
  readonly injectPoisonRows?: number;
}

export interface VerificationFilter {
  readonly category?: ScenarioCategory;
  readonly utilityId?: string;
  readonly activeOnly?: boolean;
}

export interface TwinClientPort {
  getOverview(utilityId: string): Promise<OverviewSnapshot>;
  getTopology(utilityId: string, limitMeters?: number): Promise<TopologySnapshot>;
  getComponents(): Promise<readonly SystemComponentSnapshot[]>;
  configureComponent(input: ConfigureComponentInput): Promise<SystemComponentSnapshot>;
  tickComponent(componentId: string): Promise<void>;
  getScenarios(): Promise<readonly ScenarioDescriptor[]>;
  triggerScenario(input: TriggerScenarioInput): Promise<VerificationRecord>;
  clearScenario(scenarioRunId: string): Promise<VerificationRecord>;
  getVerificationLedger(filter?: VerificationFilter): Promise<VerificationLedgerPayload>;
  getClock(): Promise<ClockSnapshot>;
  configureClock(input: ConfigureClockInput): Promise<ClockSnapshot>;
  stepClock(seconds: number): Promise<ClockSnapshot>;
  listBackfillJobs(): Promise<readonly BackfillJobResult[]>;
  runBackfill(input: RunBackfillInput): Promise<BackfillJobResult>;
  getReconcile(): Promise<TraceReconciliationSummary>;
  tripTransformer(utilityId: string, transformerId: string): Promise<void>;
  restoreTransformer(utilityId: string, transformerId: string): Promise<void>;
  tripFeeder(utilityId: string, feederId: string): Promise<void>;
  restoreFeeder(utilityId: string, feederId: string): Promise<void>;
  updateMeterState(input: UpdateMeterInput): Promise<void>;
  resetAll(): Promise<void>;
}
