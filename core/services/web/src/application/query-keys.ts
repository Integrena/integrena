import type {
  GetRawSnippetParams,
  GetWorkflowLinksParams,
  ListAuditLogParams,
  ListBatchesParams,
  ListCalendarEventsParams,
  ListConnectionEntityRecordsParams,
  ListEntityInboundEventsParams,
  ListEntityRecordsParams,
  ListExtractionsParams,
  ListNotificationDeliveriesParams,
  ListNotificationInboxParams,
  ListPoliciesParams,
  ListQuarantineParams,
  ListSchedulesParams,
  ListWorkflowsParams,
} from '../ports';

export const opsQueryKeys = {
  all: (orgUnitId: string, subject: string) => ['integrena-ops', orgUnitId, subject] as const,
  healthOverview: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'health-overview'] as const,
  pipelines: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'pipelines'] as const,
  batchesPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'batches'] as const,
  batches: (orgUnitId: string, subject: string, params?: ListBatchesParams) =>
    ['integrena-ops', orgUnitId, subject, 'batches', 'list', params ?? {}] as const,
  rawSnippet: (orgUnitId: string, subject: string, params: GetRawSnippetParams) =>
    ['integrena-ops', orgUnitId, subject, 'raw-snippet', params] as const,
  quarantinePrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'quarantine'] as const,
  quarantine: (orgUnitId: string, subject: string, params: ListQuarantineParams) =>
    ['integrena-ops', orgUnitId, subject, 'quarantine', 'list', params] as const,
  extractionsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'extractions'] as const,
  extractions: (orgUnitId: string, subject: string, params?: ListExtractionsParams) =>
    ['integrena-ops', orgUnitId, subject, 'extractions', 'list', params ?? {}] as const,
  extractionDetail: (orgUnitId: string, subject: string, jobId: string) =>
    ['integrena-ops', orgUnitId, subject, 'extractions', 'detail', jobId] as const,
  lineagePrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'lineage'] as const,
  lineageSearch: (orgUnitId: string, subject: string, query: string) =>
    ['integrena-ops', orgUnitId, subject, 'lineage', 'search', query] as const,
  connectionsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections'] as const,
  connectorCatalog: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections', 'catalog'] as const,
  connectionsList: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections', 'list'] as const,
  connectionDetail: (orgUnitId: string, subject: string, connectionId: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections', 'detail', connectionId] as const,
  connectionRuns: (orgUnitId: string, subject: string, connectionId: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections', 'runs', connectionId] as const,
  entityRuns: (orgUnitId: string, subject: string, connectionId: string, entityId: string) =>
    ['integrena-ops', orgUnitId, subject, 'connections', 'entity-runs', connectionId, entityId] as const,
  entityInboundEventsPrefix: (
    orgUnitId: string,
    subject: string,
    connectionId: string,
    entityId: string,
  ) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'connections',
      'entity-events',
      connectionId,
      entityId,
    ] as const,
  entityInboundEvents: (
    orgUnitId: string,
    subject: string,
    params: ListEntityInboundEventsParams,
  ) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'connections',
      'entity-events',
      params.connectionId,
      params.entityId,
      params.status ?? '',
      params.query ?? '',
      params.limit ?? 50,
      params.offset ?? 0,
    ] as const,
  connectionEntityRecordsPrefix: (
    orgUnitId: string,
    subject: string,
    connectionId: string,
    entityId: string,
  ) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'connections',
      'entity-records',
      connectionId,
      entityId,
    ] as const,
  connectionEntityRecords: (
    orgUnitId: string,
    subject: string,
    params: ListConnectionEntityRecordsParams,
  ) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'connections',
      'entity-records',
      params.connectionId,
      params.entityId,
      params,
    ] as const,
  connectionEntityRecordDetail: (
    orgUnitId: string,
    subject: string,
    connectionId: string,
    entityId: string,
    recordId: string,
  ) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'connections',
      'entity-record-detail',
      connectionId,
      entityId,
      recordId,
    ] as const,
  auditLogPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'audit-log'] as const,
  auditLog: (orgUnitId: string, subject: string, params?: ListAuditLogParams) =>
    ['integrena-ops', orgUnitId, subject, 'audit-log', 'list', params ?? {}] as const,
  dataPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'data'] as const,
  dataEntities: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'data', 'entities'] as const,
  dataRecordsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'data', 'records'] as const,
  dataEntityRecords: (orgUnitId: string, subject: string, params: ListEntityRecordsParams) =>
    ['integrena-ops', orgUnitId, subject, 'data', 'records', params] as const,
  dataEntityRecordDetail: (
    orgUnitId: string,
    subject: string,
    entityKey: string,
    recordId: string,
  ) => ['integrena-ops', orgUnitId, subject, 'data', 'detail', entityKey, recordId] as const,
  orphanQuality: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'data', 'quality', 'orphans'] as const,
  entityGroupDetail: (orgUnitId: string, subject: string, groupId: string, entityType: string) =>
    ['integrena-ops', orgUnitId, subject, 'entity-map', 'group', groupId, entityType] as const,
  workflowsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'workflows'] as const,
  workflowCatalog: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'workflows', 'catalog'] as const,
  workflows: (orgUnitId: string, subject: string, params?: ListWorkflowsParams) =>
    ['integrena-ops', orgUnitId, subject, 'workflows', 'list', params ?? {}] as const,
  workflowDetail: (orgUnitId: string, subject: string, workflowId: string, runId?: string) =>
    ['integrena-ops', orgUnitId, subject, 'workflows', 'detail', workflowId, runId ?? ''] as const,
  workflowLinks: (orgUnitId: string, subject: string, params: GetWorkflowLinksParams) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'workflows',
      'links',
      params.workflowId,
      params.status ?? '',
      params.limit ?? 20,
      params.cursor ?? '',
    ] as const,
  workflowSchedules: (orgUnitId: string, subject: string, params?: ListSchedulesParams) =>
    ['integrena-ops', orgUnitId, subject, 'workflows', 'schedules', params ?? {}] as const,
  notificationsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'notifications'] as const,
  notificationInbox: (orgUnitId: string, subject: string, params?: ListNotificationInboxParams) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'inbox', params ?? {}] as const,
  notificationDetail: (orgUnitId: string, subject: string, notificationId: string) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'detail', notificationId] as const,
  notificationUnreadCount: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'unread-count'] as const,
  notificationDeliveries: (
    orgUnitId: string,
    subject: string,
    params?: ListNotificationDeliveriesParams,
  ) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'deliveries', params ?? {}] as const,
  notificationRoutes: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'routes'] as const,
  notificationPreferences: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'notifications', 'preferences'] as const,
  policiesPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'policies'] as const,
  policyTypes: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'policies', 'types'] as const,
  policiesList: (orgUnitId: string, subject: string, params?: ListPoliciesParams) =>
    ['integrena-ops', orgUnitId, subject, 'policies', 'list', params ?? {}] as const,
  calendarEventsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'calendar'] as const,
  calendarEvents: (orgUnitId: string, subject: string, params?: ListCalendarEventsParams) =>
    ['integrena-ops', orgUnitId, subject, 'calendar', 'list', params ?? {}] as const,
  webhookEndpointsPrefix: (orgUnitId: string, subject: string) =>
    ['integrena-ops', orgUnitId, subject, 'webhook-endpoints'] as const,
  webhookEndpoints: (orgUnitId: string, subject: string, boundConnectionId?: string) =>
    [
      'integrena-ops',
      orgUnitId,
      subject,
      'webhook-endpoints',
      'list',
      boundConnectionId ?? 'all',
    ] as const,
  webhookRecentSamples: (orgUnitId: string, subject: string, endpointId: string, limit = 5) =>
    ['integrena-ops', orgUnitId, subject, 'webhook-endpoints', 'samples', endpointId, limit] as const,
};
