import type { CockpitNavigateFn } from '../../shared';

export interface RecordDetailConnectionScope {
  readonly connectionId: string;
  readonly entityId: string;
  readonly entityLabel?: string;
  readonly workflowId?: string;
}

export interface RecordDetailWorkflowScope {
  readonly workflowId: string;
}

export function resolveRecordDetailBackButton(params: {
  readonly connectionScope?: RecordDetailConnectionScope;
  readonly workflowScope?: RecordDetailWorkflowScope;
  readonly resolvedEntityKey: string;
  readonly onNavigate: CockpitNavigateFn;
}): { readonly label: string; readonly onClick: () => void } {
  const { connectionScope, workflowScope, resolvedEntityKey, onNavigate } = params;
  if (connectionScope?.workflowId) {
    const runWorkflowId = connectionScope.workflowId;
    return {
      label: 'Back to Run',
      onClick: () =>
        onNavigate({
          to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
          connectionId: connectionScope.connectionId,
          entityId: connectionScope.entityId,
          workflowId: runWorkflowId,
        }),
    };
  }
  if (connectionScope) {
    return {
      label: connectionScope.entityLabel ? `Back to ${connectionScope.entityLabel}` : 'Back to Entity',
      onClick: () =>
        onNavigate({
          to: '/connections/$connectionId/entities/$entityId',
          connectionId: connectionScope.connectionId,
          entityId: connectionScope.entityId,
        }),
    };
  }
  if (workflowScope) {
    return {
      label: 'Back to Run',
      onClick: () =>
        onNavigate({
          to: '/workflows/$workflowId',
          workflowId: workflowScope.workflowId,
        }),
    };
  }
  return {
    label: 'Back to Data Explorer',
    onClick: () => onNavigate({ to: '/explorer', entityKey: resolvedEntityKey }),
  };
}
