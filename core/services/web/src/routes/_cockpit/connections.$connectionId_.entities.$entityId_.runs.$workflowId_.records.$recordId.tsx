import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function ConnectionEntityRunRecordDetailRouteComponent(): React.JSX.Element {
  const { connectionId, entityId, workflowId, recordId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <RecordDetailPage
      recordId={recordId}
      connectionScope={{ connectionId, entityId, workflowId }}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute(
  '/_cockpit/connections/$connectionId_/entities/$entityId_/runs/$workflowId_/records/$recordId',
)({
  component: ConnectionEntityRunRecordDetailRouteComponent,
});
