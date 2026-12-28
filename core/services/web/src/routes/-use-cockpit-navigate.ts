import { useNavigate } from '@tanstack/react-router';
import { useCallback } from 'react';
import type { CockpitNavigateFn, CockpitNavTarget } from '../presentation/shared';

/**
 * Strongly-typed TanStack Router navigation bridge — zero `as '/'` or `as never` casts.
 */
export function useCockpitNavigate(): CockpitNavigateFn {
  const navigate = useNavigate();

  return useCallback(
    (target: CockpitNavTarget) => {
      switch (target.to) {
        case '/':
          void navigate({ to: '/' });
          return;
        case '/lineage':
          void navigate({ to: '/lineage', search: target.q ? { q: target.q } : {} });
          return;
        case '/explorer':
          void navigate({
            to: '/explorer',
            search: {
              ...(target.entityKey ? { entityKey: target.entityKey } : {}),
              ...(target.q ? { q: target.q } : {}),
              ...(target.batchId ? { batchId: target.batchId } : {}),
            },
          });
          return;
        case '/explorer/$entityKey/$recordId':
          void navigate({
            to: '/explorer/$entityKey/$recordId',
            params: { entityKey: target.entityKey, recordId: target.recordId },
          });
          return;
        case '/batches':
          void navigate({ to: '/batches' });
          return;
        case '/extractions':
          void navigate({ to: '/extractions' });
          return;
        case '/extractions/$jobId':
          void navigate({ to: '/extractions/$jobId', params: { jobId: target.jobId } });
          return;
        case '/quarantine':
          void navigate({
            to: '/quarantine',
            search: target.batchId ? { batchId: target.batchId } : {},
          });
          return;
        case '/connections':
          void navigate({
            to: '/connections',
            search: target.tab === 'active' ? { tab: 'active' } : {},
          });
          return;
        case '/connections/new':
          void navigate({
            to: '/connections/new',
            search: target.vendor ? { vendor: target.vendor } : {},
          });
          return;
        case '/connections/$connectionId':
          void navigate({
            to: '/connections/$connectionId',
            params: { connectionId: target.connectionId },
            search:
              target.tab === 'entities' || target.tab === 'webhooks'
                ? { tab: target.tab }
                : {},
          });
          return;
        case '/connections/$connectionId/entities/$entityId':
          void navigate({
            to: '/connections/$connectionId/entities/$entityId',
            params: { connectionId: target.connectionId, entityId: target.entityId },
            search:
              target.tab === 'schema' || target.tab === 'runs' || target.tab === 'settings'
                ? { tab: target.tab }
                : {},
          });
          return;
        case '/connections/$connectionId/entities/$entityId/records/$recordId':
          void navigate({
            to: '/connections/$connectionId/entities/$entityId/records/$recordId',
            params: {
              connectionId: target.connectionId,
              entityId: target.entityId,
              recordId: target.recordId,
            },
          });
          return;
        case '/connections/$connectionId/entities/$entityId/runs/$workflowId':
          void navigate({
            to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
            params: {
              connectionId: target.connectionId,
              entityId: target.entityId,
              workflowId: target.workflowId,
            },
          });
          return;
        case '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId':
          void navigate({
            to: '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId',
            params: {
              connectionId: target.connectionId,
              entityId: target.entityId,
              workflowId: target.workflowId,
              recordId: target.recordId,
            },
          });
          return;
        case '/workflows':
          void navigate({ to: '/workflows' });
          return;
        case '/workflows/definitions/$workflowType':
          void navigate({
            to: '/workflows/definitions/$workflowType',
            params: { workflowType: target.workflowType },
            search: {
              ...(target.connectionId ? { connectionId: target.connectionId } : {}),
              ...(target.entityId ? { entityId: target.entityId } : {}),
              ...(target.tab ? { tab: target.tab } : {}),
            },
          });
          return;
        case '/workflows/definitions/$workflowType/records/$entityKey/$recordId':
          void navigate({
            to: '/workflows/definitions/$workflowType/records/$entityKey/$recordId',
            params: {
              workflowType: target.workflowType,
              entityKey: target.entityKey,
              recordId: target.recordId,
            },
            search: {
              ...(target.connectionId ? { connectionId: target.connectionId } : {}),
              ...(target.entityId ? { entityId: target.entityId } : {}),
            },
          });
          return;
        case '/workflows/$workflowId':
          void navigate({
            to: '/workflows/$workflowId',
            params: { workflowId: target.workflowId },
          });
          return;
        case '/workflows/$workflowId/records/$entityKey/$recordId':
          void navigate({
            to: '/workflows/$workflowId/records/$entityKey/$recordId',
            params: {
              workflowId: target.workflowId,
              entityKey: target.entityKey,
              recordId: target.recordId,
            },
          });
          return;
        case '/policies':
          void navigate({ to: '/policies' });
          return;
        case '/calendar':
          void navigate({ to: '/calendar' });
          return;
        case '/notifications':
          void navigate({ to: '/notifications' });
          return;
        case '/notifications/$notificationId':
          void navigate({
            to: '/notifications/$notificationId',
            params: { notificationId: target.notificationId },
          });
          return;
        case '/audit-log':
          void navigate({ to: '/audit-log' });
          return;
      }
    },
    [navigate],
  );
}
