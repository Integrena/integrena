import type { ApiProblem, Result } from '@integrena/ui/network';
import type {
  ActiveConnectionCard,
  AlertCategoryValue,
  AuditLogItem,
  BatchManifest,
  BatchStatusValue,
  ConnectionDetail,
  ConnectionEntityConfig,
  ConnectionSpec,
  ConnectionTestResult,
  ConnectorCatalogItem,
  CreateCalendarEventCommand,
  CreateConnectionCommand,
  CreatePolicyCommand,
  CreateWebhookEndpointCommand,
  CreateWebhookEventRouteCommand,
  DataEntityCatalogItem,
  DataEntityRecordDetail,
  DataEntityRecordsPage,
  DeliveryReplayResult,
  DiscoverEntitiesResult,
  EntityGroupDetail,
  EntityInboundEventsPage,
  ExtractionJob,
  ExtractionJobDetail,
  ExtractionJobStatusValue,
  HealthOverview,
  LineageSearchResult,
  NotificationChannelValue,
  NotificationDeliveriesPage,
  NotificationDeliveryStatusValue,
  NotificationInboxItem,
  NotificationInboxPage,
  NotificationPreferenceItem,
  NotificationRouteItem,
  NotificationSeverityValue,
  OpsPage,
  OrphanQualityReport,
  PathInspectionResult,
  PipelineSummary,
  PolicyRecord,
  PolicyTypeDescriptor,
  QuarantinePage,
  RawSnippet,
  ReplayExecuteCommand,
  ReplayExecuteResult,
  ReplayPreviewRequest,
  ReplayPreviewResult,
  ReprocessQuarantineResult,
  RetryNotificationDeliveryResult,
  RotateWebhookSecretCommand,
  SaveConnectionEntityInput,
  SendTestNotificationResult,
  SliceReplayResult,
  StopEntitySyncResult,
  SyncRun,
  SyncStrategyValue,
  TopicInspectionResult,
  UpdateConnectionCommand,
  UpdatePolicyCommand,
  UpdateWebhookEndpointCommand,
  UpsertNotificationRouteCommand,
  WebhookRecentSample,
  OperationalCalendarEvent,
  WebhookEndpoint,
  WebhookEventRoute,
  WorkflowActionResult,
  WorkflowCatalogItem,
  WorkflowExecutionDetail,
  WorkflowExecutionPage,
  WorkflowExecutionStatusValue,
  WorkflowLinkStatusValue,
  WorkflowRunLinkTree,
  WorkflowSchedulePage,
} from '../domain';

export interface ListBatchesParams {
  readonly status?: BatchStatusValue;
  readonly hesVendor?: string;
  readonly correlationId?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface GetRawSnippetParams {
  readonly batchId: string;
  readonly offset?: number;
  readonly length?: number;
}

export interface ListQuarantineParams {
  readonly batchId: string;
  readonly reasonCode?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListExtractionsParams {
  readonly status?: ExtractionJobStatusValue;
  readonly requestedBySystem?: string;
  readonly hesVendor?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListAuditLogParams {
  readonly actorSubject?: string;
  readonly action?: string;
  readonly resourceType?: string;
  readonly resourceId?: string;
  readonly fromUtc?: string;
  readonly toUtc?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListEntityRecordsParams {
  readonly entityKey: string;
  readonly connectionId?: string;
  readonly query?: string;
  readonly status?: string;
  readonly batchId?: string;
  readonly obisCode?: string;
  readonly extraFilters?: Readonly<Record<string, string>>;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListConnectionEntityRecordsParams {
  readonly connectionId: string;
  readonly entityId: string;
  readonly query?: string;
  readonly status?: string;
  readonly batchId?: string;
  readonly obisCode?: string;
  readonly extraFilters?: Readonly<Record<string, string>>;
  readonly limit?: number;
  readonly offset?: number;
}

export interface OpsCockpitRepositoryPort {
  getHealthOverview(signal?: AbortSignal): Promise<Result<HealthOverview, ApiProblem>>;
  listPipelines(signal?: AbortSignal): Promise<Result<readonly PipelineSummary[], ApiProblem>>;
  listBatches(
    params?: ListBatchesParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<BatchManifest>, ApiProblem>>;
  getBatchRawSnippet(
    params: GetRawSnippetParams,
    signal?: AbortSignal,
  ): Promise<Result<RawSnippet, ApiProblem>>;
  listBatchQuarantine(
    params: ListQuarantineParams,
    signal?: AbortSignal,
  ): Promise<Result<QuarantinePage, ApiProblem>>;
  reprocessQuarantine(
    batchId: string,
    reason: string,
  ): Promise<Result<ReprocessQuarantineResult, ApiProblem>>;
  listExtractions(
    params?: ListExtractionsParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<ExtractionJob>, ApiProblem>>;
  getExtractionDetail(
    jobId: string,
    signal?: AbortSignal,
  ): Promise<Result<ExtractionJobDetail, ApiProblem>>;
  replayExtractionSlice(
    jobId: string,
    sliceId: string,
    reason: string,
  ): Promise<Result<SliceReplayResult, ApiProblem>>;
  replayDelivery(
    deliveryId: string,
    reason: string,
    idempotencyKey?: string,
  ): Promise<Result<DeliveryReplayResult, ApiProblem>>;
  searchLineage(
    query: string,
    signal?: AbortSignal,
  ): Promise<Result<LineageSearchResult, ApiProblem>>;
  listAuditLog(
    params?: ListAuditLogParams,
    signal?: AbortSignal,
  ): Promise<Result<OpsPage<AuditLogItem>, ApiProblem>>;
  previewReplay(request: ReplayPreviewRequest): Promise<Result<ReplayPreviewResult, ApiProblem>>;
  executeReplay(command: ReplayExecuteCommand): Promise<Result<ReplayExecuteResult, ApiProblem>>;
  listDataEntities(
    signal?: AbortSignal,
  ): Promise<Result<readonly DataEntityCatalogItem[], ApiProblem>>;
  listDataEntityRecords(
    params: ListEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>>;
  getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>>;
  getOrphanQualityReport(signal?: AbortSignal): Promise<Result<OrphanQualityReport, ApiProblem>>;
  getEntityGroupDetail(
    groupId: string,
    entityType?: string,
    signal?: AbortSignal,
  ): Promise<Result<EntityGroupDetail, ApiProblem>>;
  listConnectorCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly ConnectorCatalogItem[], ApiProblem>>;
  listConnections(
    signal?: AbortSignal,
  ): Promise<Result<readonly ActiveConnectionCard[], ApiProblem>>;
  getConnectionDetail(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<ConnectionDetail, ApiProblem>>;
  createConnection(
    command: CreateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>>;
  updateConnection(
    command: UpdateConnectionCommand,
  ): Promise<Result<ConnectionSpec, ApiProblem>>;
  deleteConnection(connectionId: string): Promise<Result<void, ApiProblem>>;
  testConnection(connectionId: string): Promise<Result<ConnectionTestResult, ApiProblem>>;
  inspectConnectionTopics(
    connectionId: string,
    params?: { readonly peekTopic?: string | null; readonly peekLimit?: number },
  ): Promise<Result<TopicInspectionResult, ApiProblem>>;
  inspectConnectionPaths(
    connectionId: string,
    params?: { readonly directory?: string; readonly globPattern?: string },
  ): Promise<Result<PathInspectionResult, ApiProblem>>;
  discoverConnectionEntities(
    connectionId: string,
  ): Promise<Result<DiscoverEntitiesResult, ApiProblem>>;
  saveConnectionEntities(
    connectionId: string,
    entities: readonly SaveConnectionEntityInput[],
  ): Promise<Result<readonly ConnectionEntityConfig[], ApiProblem>>;
  triggerEntitySync(
    connectionId: string,
    entityId: string,
    syncStrategy?: SyncStrategyValue,
  ): Promise<Result<SyncRun, ApiProblem>>;
  stopEntitySync(
    connectionId: string,
    entityId: string,
    clearSchedule?: boolean,
  ): Promise<Result<StopEntitySyncResult, ApiProblem>>;
  removeConnectionEntity(
    connectionId: string,
    entityId: string,
  ): Promise<Result<void, ApiProblem>>;
  resetEntityCheckpoint(
    connectionId: string,
    entityId: string,
    reason: string,
  ): Promise<Result<ConnectionEntityConfig, ApiProblem>>;
  listConnectionRuns(
    connectionId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>>;
  listEntityRuns(
    connectionId: string,
    entityId: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly SyncRun[], ApiProblem>>;
  listEntityInboundEvents(
    params: ListEntityInboundEventsParams,
    signal?: AbortSignal,
  ): Promise<Result<EntityInboundEventsPage, ApiProblem>>;
  listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordsPage, ApiProblem>>;
  getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
    signal?: AbortSignal,
  ): Promise<Result<DataEntityRecordDetail, ApiProblem>>;

  listWorkflowCatalog(
    signal?: AbortSignal,
  ): Promise<Result<readonly WorkflowCatalogItem[], ApiProblem>>;
  listWorkflows(
    params?: ListWorkflowsParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionPage, ApiProblem>>;
  getWorkflowDetail(
    workflowId: string,
    runId?: string,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowExecutionDetail, ApiProblem>>;
  getWorkflowLinks(
    params: GetWorkflowLinksParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowRunLinkTree, ApiProblem>>;
  cancelWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>>;
  terminateWorkflow(
    workflowId: string,
    reason: string,
    runId?: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>>;
  listWorkflowSchedules(
    params?: ListSchedulesParams,
    signal?: AbortSignal,
  ): Promise<Result<WorkflowSchedulePage, ApiProblem>>;
  pauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>>;
  unpauseSchedule(
    scheduleId: string,
    reason: string,
  ): Promise<Result<WorkflowActionResult, ApiProblem>>;
  triggerSchedule(scheduleId: string): Promise<Result<WorkflowActionResult, ApiProblem>>;

  listNotificationInbox(
    params?: ListNotificationInboxParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationInboxPage, ApiProblem>>;
  getNotificationInboxItem(
    notificationId: string,
    signal?: AbortSignal,
  ): Promise<Result<NotificationInboxItem, ApiProblem>>;
  getNotificationUnreadCount(signal?: AbortSignal): Promise<Result<number, ApiProblem>>;
  markNotificationRead(notificationId: string): Promise<Result<void, ApiProblem>>;
  markAllNotificationsRead(): Promise<Result<void, ApiProblem>>;
  acknowledgeNotification(notificationId: string): Promise<Result<void, ApiProblem>>;
  listNotificationDeliveries(
    params?: ListNotificationDeliveriesParams,
    signal?: AbortSignal,
  ): Promise<Result<NotificationDeliveriesPage, ApiProblem>>;
  retryNotificationDelivery(
    deliveryId: string,
    reason: string,
  ): Promise<Result<RetryNotificationDeliveryResult, ApiProblem>>;
  listNotificationRoutes(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationRouteItem[], ApiProblem>>;
  upsertNotificationRoute(
    command: UpsertNotificationRouteCommand,
  ): Promise<Result<NotificationRouteItem, ApiProblem>>;
  deleteNotificationRoute(routeId: string): Promise<Result<void, ApiProblem>>;
  sendTestNotification(input: {
    readonly eventType: string;
    readonly severity: NotificationSeverityValue;
    readonly title: string;
    readonly summary: string;
  }): Promise<Result<SendTestNotificationResult, ApiProblem>>;
  listNotificationPreferences(
    signal?: AbortSignal,
  ): Promise<Result<readonly NotificationPreferenceItem[], ApiProblem>>;
  updateNotificationPreference(input: {
    readonly eventType: string;
    readonly channel: NotificationChannelValue;
    readonly enabled: boolean;
  }): Promise<Result<NotificationPreferenceItem, ApiProblem>>;

  listPolicyTypes(
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyTypeDescriptor[], ApiProblem>>;
  listPolicies(
    params?: ListPoliciesParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly PolicyRecord[], ApiProblem>>;
  createPolicy(command: CreatePolicyCommand): Promise<Result<PolicyRecord, ApiProblem>>;
  updatePolicy(command: UpdatePolicyCommand): Promise<Result<PolicyRecord, ApiProblem>>;
  deletePolicy(policyId: string, reason: string): Promise<Result<void, ApiProblem>>;
  listCalendarEvents(
    params?: ListCalendarEventsParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly OperationalCalendarEvent[], ApiProblem>>;
  createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<OperationalCalendarEvent, ApiProblem>>;
  deleteCalendarEvent(eventId: string, reason: string): Promise<Result<void, ApiProblem>>;

  listWebhookEndpoints(
    boundConnectionId?: string,
    signal?: AbortSignal,
  ): Promise<Result<readonly WebhookEndpoint[], ApiProblem>>;
  createWebhookEndpoint(
    command: CreateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>>;
  updateWebhookEndpoint(
    endpointId: string,
    command: UpdateWebhookEndpointCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>>;
  rotateWebhookSecret(
    endpointId: string,
    command: RotateWebhookSecretCommand,
  ): Promise<Result<WebhookEndpoint, ApiProblem>>;
  deleteWebhookEndpoint(endpointId: string): Promise<Result<void, ApiProblem>>;
  createWebhookEventRoute(
    endpointId: string,
    command: CreateWebhookEventRouteCommand,
  ): Promise<Result<WebhookEventRoute, ApiProblem>>;
  deleteWebhookEventRoute(endpointId: string, routeId: string): Promise<Result<void, ApiProblem>>;
  listRecentWebhookSamples(
    endpointId: string,
    limit?: number,
    signal?: AbortSignal,
  ): Promise<Result<readonly WebhookRecentSample[], ApiProblem>>;
}

export interface ListPoliciesParams {
  readonly policyType?: string;
  readonly activeOnly?: boolean;
}

export interface ListCalendarEventsParams {
  readonly startDate?: string;
  readonly endDate?: string;
  readonly activeOnly?: boolean;
}

export interface ListWorkflowsParams {
  readonly status?: WorkflowExecutionStatusValue;
  readonly tag?: string;
  readonly workflowType?: string;
  readonly taskQueue?: string;
  readonly workflowIdPrefix?: string;
  readonly pageSize?: number;
  readonly nextPageToken?: string;
}

export interface GetWorkflowLinksParams {
  readonly workflowId: string;
  readonly status?: WorkflowLinkStatusValue;
  readonly limit?: number;
  readonly cursor?: string | null;
}

export interface ListSchedulesParams {
  readonly workflowType?: string;
  readonly scheduleId?: string;
  readonly pageSize?: number;
  readonly nextPageToken?: string;
}

export interface ListNotificationInboxParams {
  readonly severity?: NotificationSeverityValue;
  readonly category?: AlertCategoryValue;
  readonly unreadOnly?: boolean;
  readonly search?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListEntityInboundEventsParams {
  readonly connectionId: string;
  readonly entityId: string;
  readonly status?: string;
  readonly query?: string;
  readonly limit?: number;
  readonly offset?: number;
}

export interface ListNotificationDeliveriesParams {
  readonly status?: NotificationDeliveryStatusValue;
  readonly channel?: NotificationChannelValue;
  readonly notificationId?: string;
  readonly limit?: number;
  readonly offset?: number;
}
