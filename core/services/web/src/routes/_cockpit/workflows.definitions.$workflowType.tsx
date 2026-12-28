import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowDefinitionPage } from '../../presentation/pages';
import type { WorkflowDefinitionTab } from '../../presentation/shared';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

export interface WorkflowDefinitionSearch {
  readonly connectionId?: string;
  readonly entityId?: string;
  readonly tab?: WorkflowDefinitionTab;
}

function parseOptionalId(raw: unknown): string | undefined {
  if (typeof raw !== 'string') return undefined;
  const clean = raw.trim();
  return clean.length > 0 ? clean : undefined;
}

function parseWorkflowTab(raw: unknown): WorkflowDefinitionTab | undefined {
  if (raw === 'data' || raw === 'runs') return raw;
  return undefined;
}

function WorkflowDefinitionRouteComponent(): React.JSX.Element {
  const { workflowType } = Route.useParams();
  const { connectionId, entityId, tab } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <WorkflowDefinitionPage
      workflowType={workflowType}
      connectionId={connectionId}
      entityId={entityId}
      initialTab={tab}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/workflows/definitions/$workflowType')({
  validateSearch: (search: Record<string, unknown>): WorkflowDefinitionSearch => {
    const connectionId = parseOptionalId(search['connectionId']);
    const entityId = parseOptionalId(search['entityId']);
    const tab = parseWorkflowTab(search['tab']);
    return {
      ...(connectionId ? { connectionId } : {}),
      ...(entityId ? { entityId } : {}),
      ...(tab ? { tab } : {}),
    };
  },
  component: WorkflowDefinitionRouteComponent,
});
