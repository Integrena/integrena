import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowDefinitionPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

export interface WorkflowDefinitionSearch {
  readonly connectionId?: string;
  readonly entityId?: string;
}

function parseOptionalId(raw: unknown): string | undefined {
  if (typeof raw !== 'string') return undefined;
  const clean = raw.trim();
  return clean.length > 0 ? clean : undefined;
}

function WorkflowDefinitionRouteComponent(): React.JSX.Element {
  const { workflowType } = Route.useParams();
  const { connectionId, entityId } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <WorkflowDefinitionPage
      workflowType={workflowType}
      connectionId={connectionId}
      entityId={entityId}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute('/_cockpit/workflows/definitions/$workflowType')({
  validateSearch: (search: Record<string, unknown>): WorkflowDefinitionSearch => {
    const connectionId = parseOptionalId(search['connectionId']);
    const entityId = parseOptionalId(search['entityId']);
    return {
      ...(connectionId ? { connectionId } : {}),
      ...(entityId ? { entityId } : {}),
    };
  },
  component: WorkflowDefinitionRouteComponent,
});
