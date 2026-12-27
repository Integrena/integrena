/** TanStack Query read & mutation hooks for GridTwin Control Plane (/twin/*). */

import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { twinQueryKeys } from '@/application/query-keys';
import { useTwinContext } from '@/application/twin-context';
import type {
  ConfigureClockInput,
  ConfigureComponentInput,
  VerificationFilter,
  RunBackfillInput,
  TriggerScenarioInput,
  UpdateMeterInput,
} from '@/ports/twin-client';

export function useTwinOverview() {
  const { client, utilityId } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.overview(utilityId),
    queryFn: () => client.getOverview(utilityId),
  });
}

export function useTwinTopology(limitMeters = 50) {
  const { client, utilityId } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.topology(utilityId, limitMeters),
    queryFn: () => client.getTopology(utilityId, limitMeters),
  });
}

export function useTwinComponents() {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.components(),
    queryFn: () => client.getComponents(),
  });
}

export function useTwinScenarios() {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.scenarios(),
    queryFn: () => client.getScenarios(),
  });
}

export function useTwinVerification(filter?: VerificationFilter) {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.verification(filter),
    queryFn: () => client.getVerificationLedger(filter),
  });
}

export function useTwinClock() {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.clock(),
    queryFn: () => client.getClock(),
  });
}

export function useTwinBackfillJobs() {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.backfillJobs(),
    queryFn: () => client.listBackfillJobs(),
  });
}

export function useTwinReconcile() {
  const { client } = useTwinContext();
  return useQuery({
    queryKey: twinQueryKeys.reconcile(),
    queryFn: () => client.getReconcile(),
  });
}

export function useTwinMutations() {
  const { client, utilityId } = useTwinContext();
  const queryClient = useQueryClient();
  const invalidateAll = () => queryClient.invalidateQueries({ queryKey: twinQueryKeys.all });

  const triggerScenario = useMutation({
    mutationFn: (input: Omit<TriggerScenarioInput, 'utilityId'>) =>
      client.triggerScenario({ ...input, utilityId }),
    onSuccess: invalidateAll,
  });

  const clearScenario = useMutation({
    mutationFn: (scenarioRunId: string) => client.clearScenario(scenarioRunId),
    onSuccess: invalidateAll,
  });

  const configureComponent = useMutation({
    mutationFn: (input: ConfigureComponentInput) => client.configureComponent(input),
    onSuccess: invalidateAll,
  });

  const tickComponent = useMutation({
    mutationFn: (componentId: string) => client.tickComponent(componentId),
    onSuccess: invalidateAll,
  });

  const configureClock = useMutation({
    mutationFn: (input: ConfigureClockInput) => client.configureClock(input),
    onSuccess: invalidateAll,
  });

  const stepClock = useMutation({
    mutationFn: (seconds: number) => client.stepClock(seconds),
    onSuccess: invalidateAll,
  });

  const runBackfill = useMutation({
    mutationFn: (input: Omit<RunBackfillInput, 'utilityId'>) =>
      client.runBackfill({ ...input, utilityId }),
    onSuccess: invalidateAll,
  });

  const tripTransformer = useMutation({
    mutationFn: (transformerId: string) => client.tripTransformer(utilityId, transformerId),
    onSuccess: invalidateAll,
  });

  const restoreTransformer = useMutation({
    mutationFn: (transformerId: string) => client.restoreTransformer(utilityId, transformerId),
    onSuccess: invalidateAll,
  });

  const tripFeeder = useMutation({
    mutationFn: (feederId: string) => client.tripFeeder(utilityId, feederId),
    onSuccess: invalidateAll,
  });

  const restoreFeeder = useMutation({
    mutationFn: (feederId: string) => client.restoreFeeder(utilityId, feederId),
    onSuccess: invalidateAll,
  });

  const updateMeterState = useMutation({
    mutationFn: (input: Omit<UpdateMeterInput, 'utilityId'>) =>
      client.updateMeterState({ ...input, utilityId }),
    onSuccess: invalidateAll,
  });

  const resetAll = useMutation({
    mutationFn: () => client.resetAll(),
    onSuccess: invalidateAll,
  });

  return {
    triggerScenario,
    clearScenario,
    configureComponent,
    tickComponent,
    configureClock,
    stepClock,
    runBackfill,
    tripTransformer,
    restoreTransformer,
    tripFeeder,
    restoreFeeder,
    updateMeterState,
    resetAll,
  };
}
