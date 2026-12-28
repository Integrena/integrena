import {
  type ApiProblem,
  DataTable,
  DataTableFacetedFilter,
  type FacetedFilterOption,
} from '@integrena/ui';
import { History } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  type ConnectionEntityConfig,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  type SyncStrategyValue,
  SyncTriggerType,
} from '../../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn } from '../../../shared';
import { formatScheduleLabel } from '../entity-sync-helpers';
import { buildEntityRunColumns } from './entity-run-columns';

export interface EntityRunsTabProps {
  readonly entity: ConnectionEntityConfig;
  readonly runs: readonly SyncRun[];
  readonly isLoading: boolean;
  readonly problem: ApiProblem | null;
  readonly canOperate: boolean;
  readonly isStopPending: boolean;
  readonly isSyncPending: boolean;
  readonly onRetryFetch: () => void;
  readonly onStopSync: () => Promise<void>;
  readonly onSyncNow: (strategyOverride?: SyncStrategyValue) => Promise<void>;
  readonly onNavigate: CockpitNavigateFn;
}

const RUN_STATUS_OPTIONS: readonly FacetedFilterOption[] = [
  { value: SyncRunStatus.RUNNING, label: 'Running' },
  { value: SyncRunStatus.QUEUED, label: 'Queued' },
  { value: SyncRunStatus.COMPLETED, label: 'Completed' },
  { value: SyncRunStatus.PARTIAL, label: 'Partial' },
  { value: SyncRunStatus.FAILED, label: 'Failed' },
  { value: SyncRunStatus.CANCELED, label: 'Canceled' },
];

const RUN_TRIGGER_OPTIONS: readonly FacetedFilterOption[] = [
  { value: SyncTriggerType.MANUAL, label: 'Manual' },
  { value: SyncTriggerType.SCHEDULED, label: 'Scheduled' },
  { value: SyncTriggerType.WEBHOOK, label: 'Webhook' },
];

export function EntityRunsTab({
  entity,
  runs,
  isLoading,
  problem,
  canOperate,
  isStopPending,
  isSyncPending,
  onRetryFetch,
  onStopSync,
  onSyncNow,
  onNavigate,
}: EntityRunsTabProps): React.JSX.Element {
  const [searchValue, setSearchValue] = useState<string>('');
  const [selectedStatuses, setSelectedStatuses] = useState<Set<string>>(() => new Set());
  const [selectedTriggers, setSelectedTriggers] = useState<Set<string>>(() => new Set());

  const filteredRuns = useMemo(() => {
    const q = searchValue.trim().toLowerCase();
    return runs.filter((run) => {
      if (selectedStatuses.size > 0 && !selectedStatuses.has(run.status)) {
        return false;
      }
      if (selectedTriggers.size > 0 && !selectedTriggers.has(run.triggerType)) {
        return false;
      }
      if (!q) return true;
      return (
        run.id.toLowerCase().includes(q) ||
        run.correlationId.toLowerCase().includes(q) ||
        (run.temporalWorkflowId?.toLowerCase().includes(q) ?? false) ||
        (run.traceId?.toLowerCase().includes(q) ?? false)
      );
    });
  }, [runs, searchValue, selectedStatuses, selectedTriggers]);

  const hasActiveFilters =
    searchValue.trim().length > 0 || selectedStatuses.size > 0 || selectedTriggers.size > 0;

  const clearFilters = (): void => {
    setSearchValue('');
    setSelectedStatuses(new Set());
    setSelectedTriggers(new Set());
  };

  const runColumns = useMemo(
    () =>
      buildEntityRunColumns({
        canOperate,
        isEntityEnabled: entity.isEnabled,
        isStopPending,
        isSyncPending,
        onStopSync,
        onSyncNow,
        onInspectRun: (run) => {
          if (run.temporalWorkflowId) {
            onNavigate({
              to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
              connectionId: entity.connectionId,
              entityId: entity.id,
              workflowId: run.temporalWorkflowId,
            });
          }
        },
      }),
    [
      canOperate,
      entity.connectionId,
      entity.id,
      entity.isEnabled,
      isStopPending,
      isSyncPending,
      onNavigate,
      onStopSync,
      onSyncNow,
    ],
  );

  return (
    <div className="space-y-4">
      <ApiProblemBanner problem={problem} onRetry={onRetryFetch} />

      <DataTable
        variant="grid"
        density="comfortable"
        columns={runColumns}
        data={filteredRuns}
        getRowId={(r) => r.id}
        ariaLabel={`${entity.sourceEntityName} sync runs`}
        isLoading={isLoading}
        searchValue={searchValue}
        onSearchChange={setSearchValue}
        searchPlaceholder="Search run ID, trace ID, workflow..."
        searchAriaLabel={`Search ${entity.sourceEntityName} sync runs`}
        hasActiveFilters={hasActiveFilters}
        onClearFilters={clearFilters}
        filterSlot={
          <div className="flex flex-wrap items-center gap-2">
            <DataTableFacetedFilter
              title="Status"
              options={RUN_STATUS_OPTIONS}
              selectedValues={selectedStatuses}
              onChange={(next) => setSelectedStatuses(new Set(next))}
            />
            <DataTableFacetedFilter
              title="Trigger"
              options={RUN_TRIGGER_OPTIONS}
              selectedValues={selectedTriggers}
              onChange={(next) => setSelectedTriggers(new Set(next))}
            />
          </div>
        }
        onRowClick={(run) => {
          if (run.temporalWorkflowId) {
            onNavigate({
              to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
              connectionId: entity.connectionId,
              entityId: entity.id,
              workflowId: run.temporalWorkflowId,
            });
          }
        }}
        emptyIcon={<History aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No sync runs yet"
        emptyDescription={
          entity.syncMode === SyncMode.MANUAL
            ? 'Click Sync Now above to run an extraction, or configure a Scheduled Pull or Real-Time Webhook in Settings.'
            : `Sync is active (${formatScheduleLabel(entity)}). Every run will appear here.`
        }
        noMatchesTitle="No sync runs matched."
      />
    </div>
  );
}
