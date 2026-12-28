import { createFileRoute } from '@tanstack/react-router';
import React from 'react';
import { RecordDetailPage } from '../../presentation/pages';
import { useCockpitNavigate } from '../-use-cockpit-navigate';

function WorkflowRunRecordDetailRouteComponent(): React.JSX.Element {
  const { workflowId, entityKey, recordId } = Route.useParams();
  const onNavigate = useCockpitNavigate();
  return (
    <RecordDetailPage
      entityKey={entityKey}
      recordId={recordId}
      workflowScope={{ workflowId }}
      onNavigate={onNavigate}
    />
  );
}

export const Route = createFileRoute(
  '/_cockpit/workflows/$workflowId_/records/$entityKey/$recordId',
)({
  component: WorkflowRunRecordDetailRouteComponent,
});
