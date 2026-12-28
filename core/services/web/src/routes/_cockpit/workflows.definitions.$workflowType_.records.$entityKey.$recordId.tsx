import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

export interface WorkflowDefinitionRecordSearch {
  readonly connectionId?: string;
  readonly entityId?: string;
}

function parseOptionalId(raw: unknown): string | undefined {
  if (typeof raw !== 'string') return undefined;
  const clean = raw.trim();
  return clean.length > 0 ? clean : undefined;
}

function WorkflowDefinitionRecordDetailRouteComponent(): React.JSX.Element {
  const { workflowType, entityKey, recordId } = Route.useParams();
  const { connectionId, entityId } = Route.useSearch();
  const onNavigate = useCockpitNavigate();
  return (
    <RecordDetailPage
      entityKey={entityKey}
      recordId={recordId}
      workflowDefinitionScope={{ workflowType, connectionId, entityId }}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute(
  '/_cockpit/workflows/definitions/$workflowType_/records/$entityKey/$recordId',
)({
  validateSearch: (search: Record<string, unknown>): WorkflowDefinitionRecordSearch => {
    const connectionId = parseOptionalId(search['connectionId']);
    const entityId = parseOptionalId(search['entityId']);
    return {
      ...(connectionId ? { connectionId } : {}),
      ...(entityId ? { entityId } : {}),
    };
  },
  component: WorkflowDefinitionRecordDetailRouteComponent,
});
