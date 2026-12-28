import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { WorkflowDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function ConnectionEntityRunDetailRouteComponent(): React.JSX.Element {
  const { connectionId, entityId, workflowId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <WorkflowDetailPage
      workflowId={workflowId}
      connectionScope={{ connectionId, entityId }}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute(
  '/_cockpit/connections/$connectionId_/entities/$entityId_/runs/$workflowId',
)({
  component: ConnectionEntityRunDetailRouteComponent,
});
