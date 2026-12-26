import { Button, PageHeader } from '@integrena/ui';
import { RefreshCw } from 'lucide-react';
import React from 'react';
import { useWorkflowCatalog } from '../../application';
import type { CockpitNavigateFn } from '../shared';
import { WorkflowCatalogTab } from './workflows/WorkflowCatalogTab';

export interface WorkflowsPageProps {
  readonly onNavigate: CockpitNavigateFn;
}

export function WorkflowsPage({ onNavigate }: WorkflowsPageProps): React.JSX.Element {
  const catalogQuery = useWorkflowCatalog();
  const catalogItems = catalogQuery.data ?? [];

  return (
    <div className="space-y-6">
      <PageHeader
        title="Workflows"
        description="Deployed workflows. Select a workflow to inspect runs, data, and pipelines."
        actions={
          <Button
            type="button"
            variant="outline"
            size="sm"
            disabled={catalogQuery.isFetching}
            className="h-8 gap-1.5 text-xs"
            onClick={() => void catalogQuery.refetch()}
          >
            <RefreshCw
              aria-hidden="true"
              className={`h-3.5 w-3.5 ${catalogQuery.isFetching ? 'animate-spin' : ''}`}
            />
            <span>Refresh</span>
          </Button>
        }
      />

      <WorkflowCatalogTab
        items={catalogItems}
        isLoading={catalogQuery.isLoading}
        problem={catalogQuery.problem}
        onRetry={() => void catalogQuery.refetch()}
        onSelectWorkflow={(item) =>
          onNavigate({
            to: '/workflows/definitions/$workflowType',
            workflowType: item.workflowType,
            ...(item.connectionId ? { connectionId: item.connectionId } : {}),
            ...(item.connectionEntityId ? { entityId: item.connectionEntityId } : {}),
          })
        }
      />
    </div>
  );
}
