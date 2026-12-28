import { Button } from '@integrena/ui';
import type { PaginationState } from '@tanstack/react-table';
import { Database, Layers, Package } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  useDataEntities,
  useDataEntityRecords,
  useDebouncedValue,
  useOperatorSession,
} from '../../../application';
import {
  canOperateCockpit,
  DataEntityStorageTier,
  WorkflowBulkViewKind,
  type WorkflowCatalogItem,
} from '../../../domain';
import { ApiProblemBanner, type CockpitNavigateFn, EntityRecordsGrid } from '../../shared';
import { WorkflowDefinitionBulkView } from './WorkflowDefinitionBulkView';

export interface WorkflowDefinitionDataTabProps {
  readonly workflow: WorkflowCatalogItem;
  readonly onNavigate: CockpitNavigateFn;
}

const BULK_TAB_KEY = '__BULK__';
const DEFAULT_PAGE_SIZE = 25;

export function WorkflowDefinitionDataTab({
  workflow,
  onNavigate,
}: WorkflowDefinitionDataTabProps): React.JSX.Element {
  const { orgUnitId, capabilities } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const entitiesQuery = useDataEntities();
  const catalogByKey = useMemo(
    () => new Map((entitiesQuery.data ?? []).map((item) => [item.entityKey, item])),
    [entitiesQuery.data],
  );

  const entityOptions = useMemo(
    () =>
      workflow.entityKeys.map((key) => ({
        key,
        label: catalogByKey.get(key)?.label ?? key,
      })),
    [workflow.entityKeys, catalogByKey],
  );

  const defaultViewKey = workflow.bulkView ? BULK_TAB_KEY : (entityOptions[0]?.key ?? '');
  const [selectedView, setSelectedView] = useState<string>(defaultViewKey);
  const activeView =
    selectedView === BULK_TAB_KEY && workflow.bulkView
      ? BULK_TAB_KEY
      : entityOptions.some((opt) => opt.key === selectedView)
        ? selectedView
        : defaultViewKey;

  const [searchInput, setSearchInput] = useState('');
  const [pagination, setPagination] = useState<PaginationState>({
    pageIndex: 0,
    pageSize: DEFAULT_PAGE_SIZE,
  });

  const debouncedQuery = useDebouncedValue(searchInput.trim(), 250);
  const activeEntityKey = activeView !== BULK_TAB_KEY ? activeView : '';
  const activeSpec = activeEntityKey ? catalogByKey.get(activeEntityKey) ?? null : null;

  const activeEntityFilters = activeEntityKey ? workflow.entityFilters[activeEntityKey] : undefined;

  const recordsQuery = useDataEntityRecords({
    entityKey: activeEntityKey,
    connectionId: workflow.connectionId ?? undefined,
    query: debouncedQuery || undefined,
    extraFilters: activeEntityFilters,
    limit: pagination.pageSize,
    offset: pagination.pageIndex * pagination.pageSize,
  });

  const showSwitcher = entityOptions.length + (workflow.bulkView ? 1 : 0) > 1;
  const bulkLabel =
    workflow.bulkView === WorkflowBulkViewKind.BULK_EXTRACTIONS
      ? 'Bulk Extraction Jobs'
      : 'Ingest Batches';

  return (
    <div className="space-y-4">
      {showSwitcher ? (
        <div className="flex flex-wrap items-center gap-2" role="tablist" aria-label="Workflow data views">
          {workflow.bulkView ? (
            <Button
              type="button"
              role="tab"
              aria-selected={activeView === BULK_TAB_KEY}
              variant={activeView === BULK_TAB_KEY ? 'secondary' : 'outline'}
              size="sm"
              className="h-8 gap-1.5 text-xs"
              onClick={() => setSelectedView(BULK_TAB_KEY)}
            >
              {workflow.bulkView === WorkflowBulkViewKind.BULK_EXTRACTIONS ? (
                <Layers aria-hidden="true" className="h-3.5 w-3.5" />
              ) : (
                <Package aria-hidden="true" className="h-3.5 w-3.5" />
              )}
              <span>{bulkLabel}</span>
            </Button>
          ) : null}
          {entityOptions.map((opt) => {
            const active = activeView === opt.key;
            return (
              <Button
                key={opt.key}
                type="button"
                role="tab"
                aria-selected={active}
                variant={active ? 'secondary' : 'outline'}
                size="sm"
                className="h-8 gap-1.5 text-xs"
                onClick={() => {
                  setSelectedView(opt.key);
                  setSearchInput('');
                  setPagination({ pageIndex: 0, pageSize: DEFAULT_PAGE_SIZE });
                }}
              >
                <Database aria-hidden="true" className="h-3.5 w-3.5" />
                <span>{opt.label}</span>
              </Button>
            );
          })}
        </div>
      ) : null}

      {activeView === BULK_TAB_KEY && workflow.bulkView ? (
        <WorkflowDefinitionBulkView
          bulkView={workflow.bulkView}
          canOperate={canOperate}
          onNavigate={onNavigate}
        />
      ) : (
        <div className="space-y-3">
          <ApiProblemBanner
            problem={recordsQuery.problem ?? entitiesQuery.problem}
            onRetry={() => {
              void entitiesQuery.refetch();
              void recordsQuery.refetch();
            }}
          />
          <EntityRecordsGrid
            entityKey={activeEntityKey}
            entityLabel={recordsQuery.data?.label ?? activeSpec?.label ?? activeEntityKey}
            primaryKey={activeSpec?.primaryKey ?? 'id'}
            storageTier={activeSpec?.storageTier ?? DataEntityStorageTier.POSTGRES}
            columns={recordsQuery.data?.columns ?? activeSpec?.columns ?? []}
            piiMasked={Boolean(recordsQuery.data?.piiMasked)}
            rows={recordsQuery.data?.rows ?? []}
            totalCount={recordsQuery.data?.totalCount ?? activeSpec?.totalCount ?? 0}
            isLoading={recordsQuery.isLoading || entitiesQuery.isLoading}
            pagination={pagination}
            onPaginationChange={setPagination}
            searchValue={searchInput}
            onSearchChange={(val) => {
              setSearchInput(val);
              setPagination((prev) => (prev.pageIndex === 0 ? prev : { ...prev, pageIndex: 0 }));
            }}
            filterResetKey={`${orgUnitId}::${workflow.workflowType}::${workflow.connectionId ?? ''}::${activeEntityKey}`}
            ariaLabel={`${workflow.displayName} data records`}
            onNavigate={onNavigate}
            onRecordSelect={(recordId) =>
              onNavigate({
                to: '/workflows/definitions/$workflowType/records/$entityKey/$recordId',
                workflowType: workflow.workflowType,
                entityKey: activeEntityKey,
                recordId,
                ...(workflow.connectionId ? { connectionId: workflow.connectionId } : {}),
                ...(workflow.connectionEntityId ? { entityId: workflow.connectionEntityId } : {}),
              })
            }
          />
        </div>
      )}
    </div>
  );
}
