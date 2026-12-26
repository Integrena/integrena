import type { CockpitNavTarget } from './navigation';

const ENTITY_KEY_PATTERN = /^[a-z0-9_]{2,64}$/;

function parseExplorerEntityKey(raw: string | null): string | undefined {
  if (!raw) return undefined;
  const cleaned = raw.trim().toLowerCase();
  return ENTITY_KEY_PATTERN.test(cleaned) ? cleaned : undefined;
}

function safeDecodePathParam(raw: string): string | null {
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

/**
 * Safely parse an internal relative deep-link path (preserving query parameters and path IDs)
 * into a strongly-typed CockpitNavTarget. Rejects external URLs or protocol-relative paths.
 */
export function parseCockpitDeepLink(rawPath: string | null | undefined): CockpitNavTarget | null {
  if (!rawPath) {
    return null;
  }
  const trimmed = rawPath.trim();
  if (!trimmed.startsWith('/') || trimmed.startsWith('//')) {
    return null;
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed, 'https://cockpit.local');
  } catch {
    return null;
  }
  if (parsed.origin !== 'https://cockpit.local') {
    return null;
  }

  const pathname = parsed.pathname.replace(/\/+$/, '') || '/';
  const params = parsed.searchParams;

  if (pathname === '/') return { to: '/' };
  if (pathname === '/notifications') return { to: '/notifications' };
  if (pathname.startsWith('/notifications/')) {
    const notificationId = safeDecodePathParam(pathname.slice('/notifications/'.length));
    return notificationId ? { to: '/notifications/$notificationId', notificationId } : null;
  }
  if (pathname === '/policies') return { to: '/policies' };
  if (pathname === '/calendar') return { to: '/calendar' };
  if (pathname === '/audit-log') return { to: '/audit-log' };
  if (pathname === '/batches') return { to: '/batches' };
  if (pathname === '/lineage') {
    const q = params.get('q') ?? undefined;
    return q ? { to: '/lineage', q } : { to: '/lineage' };
  }
  if (pathname === '/explorer') {
    const entityKey = parseExplorerEntityKey(params.get('entityKey'));
    const q = params.get('q') ?? undefined;
    const batchId = params.get('batchId') ?? undefined;
    return {
      to: '/explorer',
      ...(entityKey ? { entityKey } : {}),
      ...(q ? { q } : {}),
      ...(batchId ? { batchId } : {}),
    };
  }
  if (pathname.startsWith('/explorer/')) {
    const parts = pathname.slice('/explorer/'.length).split('/').filter(Boolean);
    if (parts.length === 2) {
      const decodedKey = safeDecodePathParam(parts[0] ?? '');
      const entityKey = parseExplorerEntityKey(decodedKey);
      const recordId = safeDecodePathParam(parts[1] ?? '');
      if (entityKey && recordId) {
        return { to: '/explorer/$entityKey/$recordId', entityKey, recordId };
      }
    }
    return null;
  }
  if (pathname === '/quarantine') {
    const batchId = params.get('batchId') ?? undefined;
    return batchId ? { to: '/quarantine', batchId } : { to: '/quarantine' };
  }
  if (pathname === '/extractions') {
    return { to: '/extractions' };
  }
  if (pathname.startsWith('/extractions/')) {
    const jobId = safeDecodePathParam(pathname.slice('/extractions/'.length));
    return jobId ? { to: '/extractions/$jobId', jobId } : null;
  }
  if (pathname === '/connections') {
    const tab = params.get('tab');
    return tab === 'active' ? { to: '/connections', tab: 'active' } : { to: '/connections' };
  }
  if (pathname === '/connections/new') {
    const vendor = params.get('vendor') ?? undefined;
    return vendor ? { to: '/connections/new', vendor } : { to: '/connections/new' };
  }
  if (pathname.startsWith('/connections/')) {
    const parts = pathname.slice('/connections/'.length).split('/').filter(Boolean);
    if (parts.length === 5 && parts[1] === 'entities' && parts[3] === 'records') {
      const connectionId = safeDecodePathParam(parts[0] ?? '');
      const entityId = safeDecodePathParam(parts[2] ?? '');
      const recordId = safeDecodePathParam(parts[4] ?? '');
      if (connectionId && entityId && recordId) {
        return {
          to: '/connections/$connectionId/entities/$entityId/records/$recordId',
          connectionId,
          entityId,
          recordId,
        };
      }
      return null;
    }
    if (parts.length === 3 && parts[1] === 'entities') {
      const connectionId = safeDecodePathParam(parts[0] ?? '');
      const entityId = safeDecodePathParam(parts[2] ?? '');
      if (connectionId && entityId) {
        return {
          to: '/connections/$connectionId/entities/$entityId',
          connectionId,
          entityId,
        };
      }
      return null;
    }
    const connectionId = safeDecodePathParam(pathname.slice('/connections/'.length));
    if (!connectionId) return null;
    const tab = params.get('tab');
    return tab === 'entities' || tab === 'webhooks'
      ? { to: '/connections/$connectionId', connectionId, tab }
      : { to: '/connections/$connectionId', connectionId };
  }
  if (pathname === '/workflows') {
    return { to: '/workflows' };
  }
  if (pathname.startsWith('/workflows/definitions/')) {
    const workflowType = safeDecodePathParam(pathname.slice('/workflows/definitions/'.length));
    if (!workflowType) return null;
    const connectionId = params.get('connectionId') ?? undefined;
    const entityId = params.get('entityId') ?? undefined;
    return {
      to: '/workflows/definitions/$workflowType',
      workflowType,
      ...(connectionId ? { connectionId } : {}),
      ...(entityId ? { entityId } : {}),
    };
  }
  if (pathname.startsWith('/workflows/')) {
    const workflowId = safeDecodePathParam(pathname.slice('/workflows/'.length));
    return workflowId ? { to: '/workflows/$workflowId', workflowId } : null;
  }
  return null;
}
