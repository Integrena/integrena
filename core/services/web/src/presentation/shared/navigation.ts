export { parseCockpitDeepLink } from './navigation-deeplink';

export type ConnectionsHubTab = 'catalog' | 'active';
export type ConnectionDetailTab = 'connection' | 'entities' | 'webhooks' | 'topics' | 'paths';
export type EntityDetailTab = 'data' | 'runs' | 'events' | 'quarantine' | 'schema' | 'settings';
export type WorkflowDefinitionTab = 'data' | 'runs';

export type CockpitNavTarget =
  | { readonly to: '/' }
  | { readonly to: '/lineage'; readonly q?: string }
  | {
      readonly to: '/explorer';
      readonly entityKey?: string;
      readonly q?: string;
      readonly batchId?: string;
    }
  | {
      readonly to: '/explorer/$entityKey/$recordId';
      readonly entityKey: string;
      readonly recordId: string;
    }
  | { readonly to: '/batches' }
  | { readonly to: '/extractions' }
  | { readonly to: '/extractions/$jobId'; readonly jobId: string }
  | { readonly to: '/quarantine'; readonly batchId?: string }
  | { readonly to: '/connections'; readonly tab?: ConnectionsHubTab }
  | { readonly to: '/connections/new'; readonly vendor?: string }
  | {
      readonly to: '/connections/$connectionId';
      readonly connectionId: string;
      readonly tab?: ConnectionDetailTab;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId';
      readonly connectionId: string;
      readonly entityId: string;
      readonly tab?: EntityDetailTab;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId/records/$recordId';
      readonly connectionId: string;
      readonly entityId: string;
      readonly recordId: string;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId/runs/$workflowId';
      readonly connectionId: string;
      readonly entityId: string;
      readonly workflowId: string;
    }
  | {
      readonly to: '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId';
      readonly connectionId: string;
      readonly entityId: string;
      readonly workflowId: string;
      readonly recordId: string;
    }
  | { readonly to: '/workflows' }
  | {
      readonly to: '/workflows/definitions/$workflowType';
      readonly workflowType: string;
      readonly connectionId?: string;
      readonly entityId?: string;
      readonly tab?: WorkflowDefinitionTab;
    }
  | {
      readonly to: '/workflows/definitions/$workflowType/records/$entityKey/$recordId';
      readonly workflowType: string;
      readonly entityKey: string;
      readonly recordId: string;
      readonly connectionId?: string;
      readonly entityId?: string;
    }
  | { readonly to: '/workflows/$workflowId'; readonly workflowId: string }
  | {
      readonly to: '/workflows/$workflowId/records/$entityKey/$recordId';
      readonly workflowId: string;
      readonly entityKey: string;
      readonly recordId: string;
    }
  | { readonly to: '/policies' }
  | { readonly to: '/calendar' }
  | { readonly to: '/notifications' }
  | { readonly to: '/notifications/$notificationId'; readonly notificationId: string }
  | { readonly to: '/audit-log' };

export type CockpitNavigateFn = (target: CockpitNavTarget) => void;

const CONNECTION_ID_PREFIX = 'ig_con_';
const CONNECTION_ENTITY_ID_PREFIX = 'ig_ent_';
const SYNC_WORKFLOW_SCOPE_RE = new RegExp(
  `(?:^|:)sync:(${CONNECTION_ID_PREFIX}[a-zA-Z0-9_]+):(${CONNECTION_ENTITY_ID_PREFIX}[a-zA-Z0-9_]+)(?:[:-]|$)`,
);

export function buildWorkflowDefinitionTarget(
  workflowType: string,
  workflowId?: string | null,
): CockpitNavTarget {
  const match = workflowId ? SYNC_WORKFLOW_SCOPE_RE.exec(workflowId.trim()) : null;
  if (match?.[1] && match[2]) {
    return {
      to: '/workflows/definitions/$workflowType',
      workflowType,
      connectionId: match[1],
      entityId: match[2],
    };
  }
  return { to: '/workflows/definitions/$workflowType', workflowType };
}

export function cockpitTargetToHref(target: CockpitNavTarget): string {
  switch (target.to) {
    case '/':
      return '/';
    case '/lineage':
      return target.q ? `/lineage?q=${encodeURIComponent(target.q)}` : '/lineage';
    case '/explorer': {
      const qs = new URLSearchParams();
      if (target.entityKey) qs.set('entityKey', target.entityKey);
      if (target.q) qs.set('q', target.q);
      if (target.batchId) qs.set('batchId', target.batchId);
      const encoded = qs.toString();
      return encoded ? `/explorer?${encoded}` : '/explorer';
    }
    case '/explorer/$entityKey/$recordId':
      return `/explorer/${encodeURIComponent(target.entityKey)}/${encodeURIComponent(target.recordId)}`;
    case '/batches':
      return '/batches';
    case '/extractions':
      return '/extractions';
    case '/extractions/$jobId':
      return `/extractions/${encodeURIComponent(target.jobId)}`;
    case '/quarantine':
      return target.batchId
        ? `/quarantine?batchId=${encodeURIComponent(target.batchId)}`
        : '/quarantine';
    case '/connections':
      return target.tab === 'active' ? '/connections?tab=active' : '/connections';
    case '/connections/new':
      return target.vendor
        ? `/connections/new?vendor=${encodeURIComponent(target.vendor)}`
        : '/connections/new';
    case '/connections/$connectionId':
      return target.tab === 'entities' ||
        target.tab === 'webhooks' ||
        target.tab === 'topics' ||
        target.tab === 'paths'
        ? `/connections/${encodeURIComponent(target.connectionId)}?tab=${target.tab}`
        : `/connections/${encodeURIComponent(target.connectionId)}`;
    case '/connections/$connectionId/entities/$entityId': {
      const base = `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}`;
      return target.tab && target.tab !== 'data' ? `${base}?tab=${target.tab}` : base;
    }
    case '/connections/$connectionId/entities/$entityId/records/$recordId':
      return `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}/records/${encodeURIComponent(target.recordId)}`;
    case '/connections/$connectionId/entities/$entityId/runs/$workflowId':
      return `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}/runs/${encodeURIComponent(target.workflowId)}`;
    case '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId':
      return `/connections/${encodeURIComponent(target.connectionId)}/entities/${encodeURIComponent(target.entityId)}/runs/${encodeURIComponent(target.workflowId)}/records/${encodeURIComponent(target.recordId)}`;
    case '/workflows':
      return '/workflows';
    case '/workflows/definitions/$workflowType': {
      const qs = new URLSearchParams();
      if (target.connectionId) qs.set('connectionId', target.connectionId);
      if (target.entityId) qs.set('entityId', target.entityId);
      if (target.tab) qs.set('tab', target.tab);
      const encoded = qs.toString();
      const base = `/workflows/definitions/${encodeURIComponent(target.workflowType)}`;
      return encoded ? `${base}?${encoded}` : base;
    }
    case '/workflows/definitions/$workflowType/records/$entityKey/$recordId': {
      const qs = new URLSearchParams();
      if (target.connectionId) qs.set('connectionId', target.connectionId);
      if (target.entityId) qs.set('entityId', target.entityId);
      const encoded = qs.toString();
      const base = `/workflows/definitions/${encodeURIComponent(target.workflowType)}/records/${encodeURIComponent(target.entityKey)}/${encodeURIComponent(target.recordId)}`;
      return encoded ? `${base}?${encoded}` : base;
    }
    case '/workflows/$workflowId':
      return `/workflows/${encodeURIComponent(target.workflowId)}`;
    case '/workflows/$workflowId/records/$entityKey/$recordId':
      return `/workflows/${encodeURIComponent(target.workflowId)}/records/${encodeURIComponent(target.entityKey)}/${encodeURIComponent(target.recordId)}`;
    case '/policies':
      return '/policies';
    case '/calendar':
      return '/calendar';
    case '/notifications':
      return '/notifications';
    case '/notifications/$notificationId':
      return `/notifications/${encodeURIComponent(target.notificationId)}`;
    case '/audit-log':
      return '/audit-log';
  }
}
