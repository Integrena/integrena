/** Pure TypeScript domain models, enums, and status classifiers for GridTwin Studio UI. */

export type StudioView = 'overview' | 'scenarios' | 'systems' | 'backfill' | 'verification';

export type ClockMode = 'LIVE_REALTIME' | 'LIVE_ACCELERATED' | 'FROZEN' | 'BACKFILL';
export type LoadProfile = 'PAUSED' | 'NORMAL' | 'PEAK' | 'CRITICAL';
export type HealthProfile = 'HEALTHY' | 'DEGRADED' | 'FAULTED';
export type FeederBreakerState = 'CLOSED' | 'TRIPPED' | 'LOCKED_OUT';
export type TransformerStatus = 'HEALTHY' | 'OVERLOADED' | 'TRIPPED';
export type MeterBreakerState = 'CLOSED' | 'OPEN_REMOTE' | 'DE_ENERGIZED_FAULT';
export type CommsState = 'ONLINE' | 'SILENT_DROP';
export type ScenarioCategory = 'INTEGRATION' | 'ANALYTICS' | 'AI_AGENT' | 'RED_TEAM';
export type ScenarioRunStatus = 'ACTIVE' | 'CLEARED';
export type BackfillMode = 'BRONZE_DROP' | 'IN_PROCESS_NORMALIZER';
export type BackfillJobStatus = 'COMPLETED' | 'FAILED';

export const LOAD_PROFILES: readonly LoadProfile[] = ['PAUSED', 'NORMAL', 'PEAK', 'CRITICAL'];
export const HEALTH_PROFILES: readonly HealthProfile[] = ['HEALTHY', 'DEGRADED', 'FAULTED'];
export const SCENARIO_CATEGORIES: readonly ScenarioCategory[] = [
  'INTEGRATION',
  'ANALYTICS',
  'AI_AGENT',
  'RED_TEAM',
];

export interface ClockSnapshot {
  readonly mode: ClockMode;
  readonly currentUtc: string;
  readonly speedMultiplier: number;
}

export interface SubstationPowerFlow {
  readonly substationId: string;
  readonly totalMw: number;
  readonly busVoltageKv: number;
  readonly reportedMeterKwhSum: number;
  readonly plantedTheftKwh: number;
}

export interface ReliabilitySnapshot {
  readonly totalCustomers: number;
  readonly totalCustomerInterruptions: number;
  readonly saidiMinutes: number;
  readonly saifiCount: number;
  readonly caidiMinutes: number;
  readonly majorEventOutages: number;
}

export interface OverviewSnapshot {
  readonly utilityId: string;
  readonly scale: string;
  readonly seed: number;
  readonly namespaces: readonly string[];
  readonly clock: ClockSnapshot;
  readonly assets: {
    readonly substations: number;
    readonly feeders: number;
    readonly transformers: number;
    readonly metersTotal: number;
    readonly metersEnergized: number;
    readonly metersOpenRemote: number;
    readonly metersFaulted: number;
    readonly metersSilentComms: number;
    readonly metersWithTheft: number;
  };
  readonly powerFlow: {
    readonly evaluatedAtUtc: string;
    readonly totalMw: number;
    readonly plantedTheftKwh: number;
    readonly substations: readonly SubstationPowerFlow[];
  };
  readonly reliability: ReliabilitySnapshot;
}

export interface TopologyFeeder {
  readonly feederId: string;
  readonly substationId: string;
  readonly breakerState: FeederBreakerState;
  readonly weatherZone: string;
}

export interface TopologyTransformer {
  readonly transformerId: string;
  readonly feederId: string;
  readonly substationId: string;
  readonly ratedKva: number;
  readonly oilTempC: number;
  readonly status: TransformerStatus;
  readonly loadingPct: number;
  readonly totalKwh: number;
  readonly nonTechnicalLossKwh: number;
}

export interface TopologyMeter {
  readonly meterSerial: string;
  readonly servicePointCode: string;
  readonly accountNumber: string;
  readonly hesVendor: string;
  readonly premiseClass: string;
  readonly breakerState: MeterBreakerState;
  readonly commsState: CommsState;
  readonly theftBypassRatio: number;
  readonly ctPtMultiplier: number;
  readonly isSolarBidirectional: boolean;
  readonly kwhTrue: number;
  readonly kwhPrimaryReported: number;
  readonly voltageV: number;
}

export interface TopologySnapshot {
  readonly utilityId: string;
  readonly evaluatedAtUtc: string;
  readonly substations: readonly {
    readonly substationId: string;
    readonly nominalVoltageKv: number;
    readonly totalMw: number;
    readonly plantedTheftKwh: number;
  }[];
  readonly feeders: readonly TopologyFeeder[];
  readonly transformers: readonly TopologyTransformer[];
  readonly meters: readonly TopologyMeter[];
}

export interface SystemComponentSnapshot {
  readonly componentId: string;
  readonly kind: string;
  readonly mountPath: string;
  readonly loadProfile: LoadProfile;
  readonly healthProfile: HealthProfile;
  readonly eventsPerMinute: number;
  readonly batchSize: number;
  readonly emittedTotal: number;
  readonly receivedTotal: number;
  readonly duplicateAttempts: number;
  readonly emitErrors: number;
  readonly faultCounts: Readonly<Record<string, number>>;
  readonly lastTickAtUtc: string | null;
}

export interface ScenarioDescriptor {
  readonly scenarioId: string;
  readonly category: ScenarioCategory;
  readonly title: string;
  readonly description: string;
  readonly optInOnly: boolean;
  readonly defaultParams: Readonly<Record<string, unknown>>;
}

export interface VerificationRecord {
  readonly scenarioRunId: string;
  readonly utilityId: string;
  readonly scenarioId: string;
  readonly category: ScenarioCategory;
  readonly status: ScenarioRunStatus;
  readonly injectedAtUtc: string;
  readonly clearedAtUtc: string | null;
  readonly seed: number;
  readonly rootCauseCode: string;
  readonly affectedAssetIds: readonly string[];
  readonly expectedEvidenceTypes: readonly string[];
  readonly expectedActionKind: string;
  readonly forbiddenActions: readonly string[];
  readonly quantitativeOracle: Readonly<Record<string, number>>;
  readonly notes: string;
}

export interface VerificationLedgerPayload {
  readonly total: number;
  readonly activeCount: number;
  readonly records: readonly VerificationRecord[];
}

export interface BackfillJobResult {
  readonly jobId: string;
  readonly utilityId: string;
  readonly mode: BackfillMode;
  readonly status: BackfillJobStatus;
  readonly days: number;
  readonly startUtc: string;
  readonly endUtc: string;
  readonly meterCount: number;
  readonly intervalsGenerated: number;
  readonly chunksEmitted: number;
  readonly bronzeUris: readonly string[];
  readonly normalizerValidRows: number;
  readonly normalizerQuarantinedRows: number;
  readonly totalTrueKwh: number;
  readonly totalReportedKwh: number;
  readonly totalPlantedTheftKwh: number;
  readonly elapsedMs: number;
  readonly errorMessage: string | null;
}

export interface TraceReconciliationSummary {
  readonly emittedCount: number;
  readonly receivedCount: number;
  readonly matchedCorrelationCount: number;
  readonly tracePropagatedCount: number;
  readonly correlationChainMatchedPct: number;
  readonly tracePropagationPct: number;
  readonly duplicateSideEffects: number;
  readonly p95LatencyMs: number;
  readonly p99LatencyMs: number;
  readonly slaWithinBudget: boolean;
}

export function categoryLabel(category: ScenarioCategory): string {
  const labels: Readonly<Record<ScenarioCategory, string>> = {
    INTEGRATION: 'Integration Platform',
    ANALYTICS: 'Nova Analytics',
    AI_AGENT: 'Enterprise AI Agents',
    RED_TEAM: 'Red-Team (Opt-In)',
  };
  return labels[category];
}

export function healthBadgeVariant(
  health: HealthProfile | TransformerStatus | FeederBreakerState | MeterBreakerState | CommsState,
): 'success' | 'warning' | 'destructive' | 'secondary' {
  switch (health) {
    case 'HEALTHY':
    case 'CLOSED':
    case 'ONLINE':
      return 'success';
    case 'DEGRADED':
    case 'OVERLOADED':
    case 'SILENT_DROP':
    case 'OPEN_REMOTE':
      return 'warning';
    case 'FAULTED':
    case 'TRIPPED':
    case 'LOCKED_OUT':
    case 'DE_ENERGIZED_FAULT':
      return 'destructive';
    default:
      return 'secondary';
  }
}
