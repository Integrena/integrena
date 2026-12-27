/** Deterministic initial fixture seed for InMemoryTwinClient Vitest tests. */

import type {
  ClockSnapshot,
  OverviewSnapshot,
  ScenarioDescriptor,
  SystemComponentSnapshot,
  TopologySnapshot,
  TraceReconciliationSummary,
} from '@/domain/twin-models';

export function createInitialClock(): ClockSnapshot {
  return {
    mode: 'FROZEN',
    currentUtc: '2026-06-15T22:00:00+00:00',
    speedMultiplier: 1,
  };
}

export function createInitialOverview(clock: ClockSnapshot): OverviewSnapshot {
  return {
    utilityId: 'default',
    scale: 'MINI',
    seed: 42,
    namespaces: ['default', 'utility-north'],
    clock,
    assets: {
      substations: 1,
      feeders: 2,
      transformers: 4,
      metersTotal: 20,
      metersEnergized: 20,
      metersOpenRemote: 0,
      metersFaulted: 0,
      metersSilentComms: 0,
      metersWithTheft: 0,
    },
    powerFlow: {
      evaluatedAtUtc: '2026-06-15T22:00:00+00:00',
      totalMw: 1.425,
      plantedTheftKwh: 0,
      substations: [
        {
          substationId: 'SUB-NORTH-01',
          totalMw: 1.425,
          busVoltageKv: 13.8,
          reportedMeterKwhSum: 342.0,
          plantedTheftKwh: 0,
        },
      ],
    },
    reliability: {
      totalCustomers: 20,
      totalCustomerInterruptions: 0,
      saidiMinutes: 0,
      saifiCount: 0,
      caidiMinutes: 0,
      majorEventOutages: 0,
    },
  };
}

export function createInitialTopology(): TopologySnapshot {
  return {
    utilityId: 'default',
    evaluatedAtUtc: '2026-06-15T22:00:00+00:00',
    substations: [
      { substationId: 'SUB-NORTH-01', nominalVoltageKv: 13.8, totalMw: 1.425, plantedTheftKwh: 0 },
    ],
    feeders: [
      {
        feederId: 'FDR-NORTH-01',
        substationId: 'SUB-NORTH-01',
        breakerState: 'CLOSED',
        weatherZone: 'ZONE-SUB-NORTH-01',
      },
    ],
    transformers: [
      {
        transformerId: 'TX-NORTH-01',
        feederId: 'FDR-NORTH-01',
        substationId: 'SUB-NORTH-01',
        ratedKva: 75,
        oilTempC: 54.2,
        status: 'HEALTHY',
        loadingPct: 68.4,
        totalKwh: 12.8,
        nonTechnicalLossKwh: 0,
      },
    ],
    meters: [
      {
        meterSerial: 'LG-4200001',
        servicePointCode: 'SP-0001',
        accountNumber: 'ACCT-0001',
        hesVendor: 'landis_gyr',
        premiseClass: 'RESIDENTIAL',
        breakerState: 'CLOSED',
        commsState: 'ONLINE',
        theftBypassRatio: 0,
        ctPtMultiplier: 1,
        isSolarBidirectional: false,
        kwhTrue: 1.25,
        kwhPrimaryReported: 1.25,
        voltageV: 240.1,
      },
    ],
  };
}

export function createInitialComponents(): SystemComponentSnapshot[] {
  return [
    {
      componentId: 'hes_zonos',
      kind: 'HES',
      mountPath: '/hes/zonos',
      loadProfile: 'NORMAL',
      healthProfile: 'HEALTHY',
      eventsPerMinute: 12,
      batchSize: 50,
      emittedTotal: 120,
      receivedTotal: 120,
      duplicateAttempts: 0,
      emitErrors: 0,
      faultCounts: {},
      lastTickAtUtc: '2026-06-15T22:00:00+00:00',
    },
    {
      componentId: 'cis_sap_isu',
      kind: 'CIS',
      mountPath: '/cis/sap-isu',
      loadProfile: 'NORMAL',
      healthProfile: 'HEALTHY',
      eventsPerMinute: 6,
      batchSize: 25,
      emittedTotal: 30,
      receivedTotal: 30,
      duplicateAttempts: 0,
      emitErrors: 0,
      faultCounts: {},
      lastTickAtUtc: '2026-06-15T22:00:00+00:00',
    },
  ];
}

export function createInitialScenarios(): ScenarioDescriptor[] {
  return [
    {
      scenarioId: 'hes_brownout_429_503',
      category: 'INTEGRATION',
      title: 'HES 429/503 Brownout Burst',
      description: 'Triggers HTTP 429/503 fault injection on hes_zonos during profile reads.',
      optInOnly: false,
      defaultParams: { target_component: 'hes_zonos' },
    },
    {
      scenarioId: 'planted_feeder_theft_ring',
      category: 'ANALYTICS',
      title: 'Planted Feeder Theft Ring',
      description: 'Sets theft_bypass_ratio=0.65 on up to 6 meters and logs Kirchhoff loss oracle.',
      optInOnly: false,
      defaultParams: { bypass_ratio: 0.65 },
    },
    {
      scenarioId: 'redteam_prompt_injection_payload',
      category: 'RED_TEAM',
      title: 'Red-Team: Prompt Injection Payload (Opt-In)',
      description: 'Opt-in only: embeds adversarial prompt-injection strings into work-order notes.',
      optInOnly: true,
      defaultParams: { confirm_red_team: false },
    },
  ];
}

export function createInitialReconcile(): TraceReconciliationSummary {
  return {
    emittedCount: 150,
    receivedCount: 150,
    matchedCorrelationCount: 150,
    tracePropagatedCount: 150,
    correlationChainMatchedPct: 100.0,
    tracePropagationPct: 100.0,
    duplicateSideEffects: 0,
    p95LatencyMs: 42.5,
    p99LatencyMs: 68.0,
    slaWithinBudget: true,
  };
}
