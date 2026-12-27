/** Centralized TanStack Query key factory for GridTwin Studio. */

import type { VerificationFilter } from '@/ports/twin-client';

export const twinQueryKeys = {
  all: ['gridtwin'] as const,
  overview: (utilityId: string) => [...twinQueryKeys.all, 'overview', utilityId] as const,
  topology: (utilityId: string, limitMeters: number) =>
    [...twinQueryKeys.all, 'topology', utilityId, limitMeters] as const,
  components: () => [...twinQueryKeys.all, 'components'] as const,
  scenarios: () => [...twinQueryKeys.all, 'scenarios'] as const,
  verification: (filter?: VerificationFilter) =>
    [
      ...twinQueryKeys.all,
      'verification',
      filter?.category ?? 'ALL',
      filter?.utilityId ?? 'ALL',
      Boolean(filter?.activeOnly),
    ] as const,
  clock: () => [...twinQueryKeys.all, 'clock'] as const,
  backfillJobs: () => [...twinQueryKeys.all, 'backfill-jobs'] as const,
  reconcile: () => [...twinQueryKeys.all, 'reconcile'] as const,
};
