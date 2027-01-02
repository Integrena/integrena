import type {
  AlertCategoryValue,
  BatchStatusValue,
  CalendarEventKindValue,
  CanonicalSyncEntityTypeValue,
  CertExpiryStatusValue,
  CircuitBreakerStateValue,
  ConnectionAuthTypeValue,
  ConnectionCategoryValue,
  ConnectionProtocolValue,
  ConnectionStatusValue,
  ConnectionTestStatusValue,
  DeliveryStatusValue,
  DiagnosisSeverityValue,
  DiscoverySourceValue,
  DiscoveryStrategyValue,
  ExecutionEngineValue,
  ExtractionJobStatusValue,
  ExtractionSliceStatusValue,
  NotificationChannelValue,
  NotificationDeliveryStatusValue,
  NotificationSeverityValue,
  PolicyFieldTypeValue,
  ReplayStageValue,
  ReplayStatusValue,
  ReplayTargetTypeValue,
  ResourceInspectionKindValue,
  SyncFromWindowValue,
  SyncModeValue,
  SyncRunStatusValue,
  SyncStrategyValue,
  SyncTriggerTypeValue,
  WebhookDispatchModeValue,
  WebhookPayloadSemanticValue,
  WebhookSampleMatchStatusValue,
  WebhookVerificationStrategyValue,
  WorkflowBulkViewKindValue,
  WorkflowExecutionStatusValue,
  WorkflowLinkKindValue,
  WorkflowLinkStatusValue,
  WorkflowRecordsTabModeValue,
  WorkflowTriggerKindValue,
} from './enums';

export interface OpsPage<TItem> {
  readonly items: readonly TItem[];
  readonly totalCount: number;
}

export interface HealthKpiCard {
  readonly key: string;
  readonly label: string;
  readonly entityKey: string;
  readonly value: number;
  readonly severityExceeded: boolean;
}

export interface HealthOverview {
  readonly instanceId: string;
  readonly env: string;
  readonly computedAtUtc: string;
  readonly inboundEvents24h: number;
  readonly quarantinedEvents24h: number;
  readonly deliveriesSucceeded24h: number;
  readonly deliveriesFailed24h: number;
  readonly deliverySuccessRatePct: number | null;
  readonly activeWorkflows: number;
  readonly failedWorkflows24h: number;
  readonly activeConnections: number;
  readonly unhealthyConnections: number;
  readonly waitingCorrelations: number;
  readonly expiredCorrelations24h: number;
  readonly extraKpis: readonly HealthKpiCard[];
}

export interface PipelineStageNode {
  readonly stageId: string;
  readonly label: string;
  readonly kind: string;
  readonly processed24h: number;
  readonly failed24h: number;
  readonly lagCount: number;
}

export interface PipelineEdge {
  readonly sourceStageId: string;
  readonly targetStageId: string;
}

export interface PipelineSummary {
  readonly pipelineId: string;
  readonly name: string;
  readonly stages: readonly PipelineStageNode[];
  readonly edges: readonly PipelineEdge[];
}

export interface BatchManifest {
  readonly id: string;
  readonly hesVendor: string;
  readonly hesEndpointKey: string;
  readonly correlationId: string | null;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly bronzeBytes: number;
  readonly silverUri: string | null;
  readonly quarantineUri: string | null;
  readonly rawRowCount: number;
  readonly validRowCount: number;
  readonly quarantinedRowCount: number;
  readonly duplicateRowCount: number;
  readonly isZeroLossBalanced: boolean;
  readonly status: BatchStatusValue;
  readonly receivedAtUtc: string;
  readonly normalizedAtUtc: string | null;
}

export interface RawSnippet {
  readonly batchId: string;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly offset: number;
  readonly bytesReturned: number;
  readonly contentUtf8: string;
}

export interface QuarantineRow {
  readonly meterSerial: string;
  readonly reasonCode: string;
  readonly remediationHint: string;
  readonly intervalStartUtc: string | null;
  readonly obisCode: string | null;
  readonly rawValue: string | null;
  readonly detail: string | null;
  readonly rawByteOffset: number | null;
  readonly rawByteLength: number | null;
}

export interface QuarantinePage {
  readonly batchId: string;
  readonly totalCount: number;
  readonly rows: readonly QuarantineRow[];
}

export interface ReprocessQuarantineResult {
  readonly batchId: string;
  readonly quarantineUri: string;
  readonly reprocessWorkflowId: string;
  readonly auditLogId: string;
}

export interface ExtractionJob {
  readonly id: string;
  readonly correlationId: string;
  readonly temporalWorkflowId: string;
  readonly requestedBySystem: string;
  readonly rangeStartUtc: string;
  readonly rangeEndUtc: string;
  readonly deliveryMode: string;
  readonly totalSlices: number;
  readonly completedSlices: number;
  readonly failedSlices: number;
  readonly status: ExtractionJobStatusValue;
  readonly createdAtUtc: string;
  readonly completedAtUtc: string | null;
}

export interface ExtractionSlice {
  readonly id: string;
  readonly jobId: string;
  readonly hesVendor: string;
  readonly hesEndpointKey: string;
  readonly sliceStartUtc: string;
  readonly sliceEndUtc: string;
  readonly meterCount: number;
  readonly status: ExtractionSliceStatusValue;
  readonly batchManifestId: string | null;
  readonly lastErrorCode: string | null;
  readonly lastErrorDetail: string | null;
  readonly dispatchedAtUtc: string | null;
  readonly completedAtUtc: string | null;
}

export interface LiveExtractionProgress {
  readonly correlationId: string;
  readonly totalSlices: number;
  readonly dispatchedSlices: number;
  readonly completedSlices: number;
  readonly failedSlices: number;
  readonly timedOutSlices: number;
}

export interface ExtractionJobDetail {
  readonly job: ExtractionJob;
  readonly slices: readonly ExtractionSlice[];
  readonly liveProgress: LiveExtractionProgress | null;
}

export interface SliceReplayResult {
  readonly jobId: string;
  readonly sliceId: string;
  readonly replayWorkflowId: string;
  readonly auditLogId: string;
}

export interface DeliveryReplayResult {
  readonly deliveryId: string;
  readonly replayId: string;
  readonly newTraceId: string;
  readonly auditLogId: string;
  readonly wasIdempotencyHit: boolean;
}

export interface DiagnosisCard {
  readonly severity: DiagnosisSeverityValue;
  readonly hasFailures?: boolean;
  readonly headline: string;
  readonly remediationHint: string;
}

export interface LineageMatchedRecord {
  readonly entityKey: string;
  readonly label: string;
  readonly recordId: string;
  readonly displayKey: string;
  readonly piiProtected: boolean;
  readonly data: Readonly<Record<string, unknown>>;
}

export interface LineageRelatedRecord {
  readonly entityKey: string;
  readonly label: string;
  readonly relationshipLabel: string;
  readonly direction: string;
  readonly recordId: string;
  readonly displayKey: string;
  readonly data: Readonly<Record<string, unknown>>;
}

export interface LineageGemEntry {
  readonly id: string;
  readonly groupId: string;
  readonly connectionId: string;
  readonly externalSystem: string;
  readonly externalEntity: string;
  readonly externalId: string;
  readonly entityType: string;
  readonly lifecycleState: string;
  readonly lastOperation: string;
  readonly syncStatus: string;
  readonly lastTraceId: string | null;
  readonly lastErrorCode: string | null;
  readonly lastErrorSummary: string | null;
}

export interface LineageBatchSummary {
  readonly id: string;
  readonly hesVendor: string;
  readonly bronzeUri: string;
  readonly bronzeSha256: string;
  readonly silverUri: string | null;
  readonly status: BatchStatusValue;
  readonly rawRowCount: number;
  readonly validRowCount: number;
  readonly quarantinedRowCount: number;
}

export interface LineageDeliverySummary {
  readonly id: string;
  readonly targetSystem: string;
  readonly transport: string;
  readonly status: DeliveryStatusValue;
  readonly externalAckId: string | null;
  readonly httpStatusCode: number | null;
  readonly errorCode: string | null;
  readonly idempotencyKey?: string | null;
  readonly entityType?: string | null;
  readonly entityId?: string | null;
  readonly containsPii?: boolean | null;
  readonly traceId?: string | null;
  readonly correlationId?: string | null;
  readonly attemptCount?: number | null;
  readonly recordCount?: number | null;
  readonly payloadSha256?: string | null;
  readonly errorDetail?: string | null;
  readonly outboundPayloadUri?: string | null;
  readonly payloadHotRef?: string | null;
  readonly payloadReadSource?: string | null;
  readonly requestPayloadJson?: Readonly<Record<string, unknown>> | null;
  readonly responsePayloadJson?: Readonly<Record<string, unknown>> | null;
  readonly createdAtUtc?: string | null;
  readonly deliveredAtUtc?: string | null;
}

export interface LineageTraceItem {
  readonly traceId: string;
  readonly parentTraceId: string | null;
  readonly originalTraceId: string | null;
  readonly correlationId: string | null;
  readonly status: string;
  readonly primaryLayer: string;
  readonly replayCount: number;
  readonly createdAt: string | null;
}

export interface LineageSearchResult {
  readonly query: string;
  readonly piiMasked: boolean;
  readonly diagnosis: DiagnosisCard;
  readonly matchedRecords: readonly LineageMatchedRecord[];
  readonly relatedRecords: readonly LineageRelatedRecord[];
  readonly rawEvents: readonly DataRecordRawEventLineage[];
  readonly traces: readonly LineageTraceItem[];
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly gemEntries: readonly LineageGemEntry[];
  readonly workflowLinks?: readonly WorkflowLinkNode[];
}

export interface ConnectionHealthItem {
  readonly connectionId: string;
  readonly name: string;
  readonly vendor: string;
  readonly protocol: string;
  readonly endpointUrl: string;
  readonly reachable: boolean;
  readonly circuitState: CircuitBreakerStateValue;
  readonly certStatus: CertExpiryStatusValue;
  readonly certExpiresAtUtc: string | null;
  readonly certDaysRemaining: number | null;
  readonly certSubject: string | null;
  readonly detail: string | null;
}

export interface AuditLogItem {
  readonly id: string;
  readonly actorSubject: string;
  readonly action: string;
  readonly resourceType: string;
  readonly resourceId: string;
  readonly reason: string;
  readonly metadata: Readonly<Record<string, string>>;
  readonly createdAtUtc: string;
}

export interface ReplayPreviewRequest {
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly modifiedPayload?: Readonly<Record<string, unknown>> | null;
}

export interface ReplayPreviewResult {
  readonly targetId: string;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetStage: ReplayStageValue;
  readonly affectedEntityCount: number;
  readonly totalRecordCount: number;
  readonly windowStartUtc: string;
  readonly windowEndUtc: string;
  readonly estimatedDurationSeconds: number;
  readonly willDeliverToEgress: boolean;
  readonly requiresIdempotencyKey: boolean;
}

export interface ReplayExecuteCommand {
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly reason: string;
  readonly idempotencyKey?: string;
  readonly originalTraceId?: string | null;
  readonly correlationId?: string | null;
  readonly payloadOverride?: Readonly<Record<string, unknown>> | null;
}

export interface ReplayExecuteResult {
  readonly replayId: string;
  readonly traceId: string;
  readonly targetStage: ReplayStageValue;
  readonly targetType: ReplayTargetTypeValue;
  readonly targetId: string;
  readonly status: ReplayStatusValue;
  readonly initiatedAtUtc: string;
  readonly auditLogId: string;
  readonly wasIdempotencyHit: boolean;
}

export interface DataEntityColumn {
  readonly key: string;
  readonly label: string;
  readonly dataType: string;
  readonly primary: boolean;
  readonly pii: boolean;
  readonly filterable: boolean;
  readonly sortable: boolean;
  readonly hiddenByDefault: boolean;
}

export interface DataEntityCatalogItem {
  readonly entityKey: string;
  readonly label: string;
  readonly canonicalEntityType: string;
  readonly primaryKey: string;
  readonly storageTier: string;
  readonly piiProtected: boolean;
  readonly totalCount: number;
  readonly columns: readonly DataEntityColumn[];
}

export interface DataEntityRecordsPage {
  readonly entityKey: string;
  readonly label: string;
  readonly totalCount: number;
  readonly limit: number;
  readonly offset: number;
  readonly piiMasked: boolean;
  readonly columns: readonly DataEntityColumn[];
  readonly rows: readonly Readonly<Record<string, unknown>>[];
}

export interface DataRecordRawEventLineage {
  readonly id: string;
  readonly sourceSystem: string;
  readonly eventType: string;
  readonly status: string;
  readonly quarantineReasonCode?: string | null;
  readonly payloadSha256: string;
  readonly payloadBytes: number;
  readonly bronzeUri: string | null;
  readonly payloadHotRef?: string | null;
  readonly sourceStreamRef?: string | null;
  readonly remediationHint?: string | null;
  readonly payloadReadSource?: string | null;
  readonly traceId?: string | null;
  readonly correlationId?: string | null;
  readonly httpStatusCode?: number | null;
  readonly requestPayloadJson?: Readonly<Record<string, unknown>> | null;
  readonly responsePayloadJson?: Readonly<Record<string, unknown>> | null;
  readonly receivedAtUtc: string;
  readonly processedAtUtc?: string | null;
}

export interface EntityInboundEventsPage {
  readonly items: readonly DataRecordRawEventLineage[];
  readonly totalCount: number;
  readonly quarantinedCount: number;
}

export interface DataRecordGemEntry {
  readonly externalSystem: string;
  readonly externalId: string;
  readonly entityType: string;
}

export interface DataRecordContextItem {
  readonly key: string;
  readonly label: string;
  readonly value: string;
  readonly targetEntityKey: string | null;
  readonly targetRecordId: string | null;
  readonly searchEntityKey: string | null;
  readonly searchQuery: string | null;
}

export interface DataRecordLineage {
  readonly contextItems: readonly DataRecordContextItem[];
  readonly rawEvent: DataRecordRawEventLineage | null;
  readonly batches: readonly LineageBatchSummary[];
  readonly deliveries: readonly LineageDeliverySummary[];
  readonly gemEntries: readonly DataRecordGemEntry[];
  readonly traces: readonly LineageTraceItem[];
  readonly workflowId?: string | null;
}

export interface DataEntityRecordDetail {
  readonly entityKey: string;
  readonly recordId: string;
  readonly piiMasked: boolean;
  readonly columns: readonly DataEntityColumn[];
  readonly data: Readonly<Record<string, unknown>>;
  readonly lineage: DataRecordLineage;
}

export interface OrphanQualityCheck {
  readonly checkKey: string;
  readonly label: string;
  readonly sourceEntityKey: string;
  readonly targetEntityKey: string;
  readonly orphanCount: number;
  readonly sampleKeys: readonly string[];
}

export interface OrphanQualityReport {
  readonly totalOrphanCount: number;
  readonly checks: readonly OrphanQualityCheck[];
}

export interface OnboardingCapabilityProfile {
  readonly discoveryStrategy: DiscoveryStrategyValue;
  readonly supportsEntityDiscovery: boolean;
  readonly supportsWebhookIngress: boolean;
  readonly supportsTopicInspection: boolean;
  readonly supportsPathInspection: boolean;
  readonly inspectionTabs: readonly ResourceInspectionKindValue[];
}

export interface ConnectorCatalogItem {
  readonly vendor: string;
  readonly name: string;
  readonly category: ConnectionCategoryValue;
  readonly protocol: ConnectionProtocolValue;
  readonly description: string;
  readonly defaultAuthType: ConnectionAuthTypeValue;
  readonly capabilities: OnboardingCapabilityProfile;
  readonly sampleEndpointUrl: string;
}

export interface ConnectionSpec {
  readonly id: string;
  readonly slug: string;
  readonly name: string;
  readonly category: ConnectionCategoryValue;
  readonly vendor: string;
  readonly protocol: ConnectionProtocolValue;
  readonly endpointUrl: string;
  readonly authType: ConnectionAuthTypeValue;
  readonly secretRef: string | null;
  readonly mtlsCertPath: string | null;
  readonly status: ConnectionStatusValue;
  readonly publicConfigJson: Readonly<Record<string, unknown>>;
  readonly lastTestedAtUtc: string | null;
  readonly lastTestStatus: ConnectionTestStatusValue | null;
  readonly createdAtUtc: string;
  readonly updatedAtUtc: string;
}

export interface ActiveConnectionCard {
  readonly connection: ConnectionSpec;
  readonly entityCount: number;
  readonly enabledEntityCount: number;
  readonly totalRecordsSynced: number;
  readonly lastSyncedAtUtc: string | null;
  readonly health: ConnectionHealthItem | null;
}

export interface ConnectionEntityConfig {
  readonly id: string;
  readonly connectionId: string;
  readonly sourceEntityName: string;
  readonly canonicalEntityType: CanonicalSyncEntityTypeValue;
  readonly isEnabled: boolean;
  readonly syncMode: SyncModeValue;
  readonly syncStrategy: SyncStrategyValue;
  readonly syncFrom: SyncFromWindowValue;
  readonly syncFromAtUtc: string | null;
  readonly scheduleInterval: string | null;
  readonly temporalScheduleId: string | null;
  readonly entitySchema: Readonly<Record<string, unknown>>;
  readonly checkpointCursor: string | null;
  readonly totalRecordsSynced: number;
  readonly lastSyncedAtUtc: string | null;
  readonly updatedAtUtc: string;
}

export interface SyncRun {
  readonly id: string;
  readonly connectionEntityId: string;
  readonly triggerType: SyncTriggerTypeValue;
  readonly syncStrategy: SyncStrategyValue;
  readonly executionEngine?: ExecutionEngineValue;
  readonly status: SyncRunStatusValue;
  readonly temporalWorkflowId: string | null;
  readonly traceId?: string | null;
  readonly correlationId: string;
  readonly recordsFetched: number;
  readonly recordsSynced: number;
  readonly recordsFailed: number;
  readonly errorDetail: string | null;
  readonly startedAtUtc: string;
  readonly completedAtUtc: string | null;
}

export interface StopEntitySyncResult {
  readonly entity: ConnectionEntityConfig;
  readonly canceledRunIds: readonly string[];
  readonly scheduleCleared: boolean;
}

export interface ConnectionDetail {
  readonly connection: ConnectionSpec;
  readonly capabilities: OnboardingCapabilityProfile;
  readonly entities: readonly ConnectionEntityConfig[];
  readonly recentRuns: readonly SyncRun[];
  readonly health: ConnectionHealthItem | null;
}

export interface ConnectionTestResult {
  readonly connection: ConnectionSpec;
  readonly status: ConnectionTestStatusValue;
  readonly detail: string;
  readonly testedAtUtc: string;
}

export interface DiscoveredEntityField {
  readonly name: string;
  readonly fieldType: string;
  readonly nullable: boolean;
}

export interface DiscoveredEntity {
  readonly name: string;
  readonly canonicalEntityType: CanonicalSyncEntityTypeValue | null;
  readonly primaryKey: string;
  readonly description: string;
  readonly fields: readonly DiscoveredEntityField[];
  readonly alreadySelected: boolean;
}

export interface DiscoverEntitiesResult {
  readonly discoverySource: DiscoverySourceValue;
  readonly items: readonly DiscoveredEntity[];
}

export interface InspectedTopic {
  readonly topic: string;
  readonly partitionCount: number;
}

export interface InspectedMessageSample {
  readonly topic: string;
  readonly partition: number;
  readonly offset: number;
  readonly key: string | null;
  readonly payloadPreview: string;
  readonly timestampUtc: string | null;
  readonly truncated: boolean;
}

export interface TopicInspectionResult {
  readonly connectionId: string;
  readonly topics: readonly InspectedTopic[];
  readonly samples: readonly InspectedMessageSample[];
}

export interface InspectedPathEntry {
  readonly path: string;
  readonly name: string;
  readonly sizeBytes: number;
  readonly modifiedAtUtc: string | null;
  readonly isDirectory: boolean;
  readonly matchesGlob: boolean;
}

export interface PathInspectionResult {
  readonly connectionId: string;
  readonly directory: string;
  readonly globPattern: string;
  readonly matchedCount: number;
  readonly entries: readonly InspectedPathEntry[];
}

export interface CreateConnectionCommand {
  readonly slug: string;
  readonly name: string;
  readonly category: ConnectionCategoryValue;
  readonly vendor: string;
  readonly protocol: ConnectionProtocolValue;
  readonly endpointUrl: string;
  readonly authType: ConnectionAuthTypeValue;
  readonly secretRef?: string | null;
  readonly mtlsCertPath?: string | null;
  readonly publicConfigJson?: Readonly<Record<string, unknown>>;
}

export interface UpdateConnectionCommand {
  readonly connectionId: string;
  readonly name?: string;
  readonly endpointUrl?: string;
  readonly authType?: ConnectionAuthTypeValue;
  readonly secretRef?: string | null;
  readonly mtlsCertPath?: string | null;
  readonly status?: ConnectionStatusValue;
  readonly publicConfigJson?: Readonly<Record<string, unknown>>;
}

export interface SaveConnectionEntityInput {
  readonly sourceEntityName: string;
  readonly canonicalEntityType: CanonicalSyncEntityTypeValue;
  readonly isEnabled: boolean;
  readonly syncMode: SyncModeValue;
  readonly syncStrategy?: SyncStrategyValue;
  readonly syncFrom?: SyncFromWindowValue;
  readonly syncFromAtUtc?: string | null;
  readonly scheduleInterval?: string | null;
  readonly entitySchema?: Readonly<Record<string, unknown>> | null;
}

export interface WorkflowExecutionSummary {
  readonly workflowId: string;
  readonly runId: string;
  readonly workflowType: string;
  readonly displayName?: string;
  readonly tags: readonly string[];
  readonly triggerLabel?: string;
  readonly targetSummary?: string | null;
  readonly status: WorkflowExecutionStatusValue;
  readonly taskQueue: string;
  readonly startTimeUtc: string | null;
  readonly closeTimeUtc: string | null;
  readonly executionDurationMs: number | null;
  readonly historyLength: number;
  readonly recordsSummary?: string | null;
}

export interface WorkflowCatalogItem {
  readonly workflowType: string;
  readonly displayName: string;
  readonly tags: readonly string[];
  readonly triggerKinds: readonly WorkflowTriggerKindValue[];
  readonly taskQueue: string;
  readonly description: string;
  readonly entityKeys: readonly string[];
  readonly entityFilters: Readonly<Record<string, Readonly<Record<string, string>>>>;
  readonly bulkView: WorkflowBulkViewKindValue | null;
  readonly isSystem: boolean;
  readonly connectionId: string | null;
  readonly connectionEntityId: string | null;
  readonly workflowIdPrefix: string | null;
  readonly scheduleId: string | null;
  readonly activeScheduleCount: number;
  readonly nextScheduledRunUtc: string | null;
  readonly latestRunId: string | null;
  readonly latestRunStatus: WorkflowExecutionStatusValue | null;
  readonly latestRunStartedAtUtc: string | null;
  readonly flowGroupKey?: string | null;
  readonly flowGroupLabel?: string | null;
  readonly parentWorkflowType?: string | null;
  readonly stepOrder?: number;
  readonly waitingLinksCount?: number;
}

export interface WorkflowLinkNode {
  readonly id: string;
  readonly moduleName: string;
  readonly rootWorkflowId: string;
  readonly parentWorkflowId: string;
  readonly parentWorkflowType: string;
  readonly parentDisplayName?: string | null;
  readonly parentTriggerLabel?: string | null;
  readonly childWorkflowId: string | null;
  readonly childWorkflowType: string | null;
  readonly childDisplayName?: string | null;
  readonly childTriggerLabel?: string | null;
  readonly linkKind: WorkflowLinkKindValue;
  readonly status: WorkflowLinkStatusValue;
  readonly correlationKey: string;
  readonly secondaryKey: string | null;
  readonly itemLabel: string | null;
  readonly waitingOnLabel: string | null;
  readonly rootTraceId: string | null;
  readonly childTraceId: string | null;
  readonly connectionId: string | null;
  readonly vendor: string | null;
  readonly expiresAtUtc: string | null;
  readonly linkedAtUtc: string | null;
  readonly completedAtUtc: string | null;
  readonly createdAtUtc: string;
  readonly updatedAtUtc: string;
}

export interface WorkflowLinkStatusCounts {
  readonly waiting: number;
  readonly running: number;
  readonly completed: number;
  readonly failed: number;
  readonly expired: number;
  readonly cancelled: number;
  readonly lateSuppressed: number;
  readonly total: number;
}

export interface WorkflowRunLinkTree {
  readonly workflowId: string;
  readonly parentLink: WorkflowLinkNode | null;
  readonly counts: WorkflowLinkStatusCounts;
  readonly items: readonly WorkflowLinkNode[];
  readonly nextCursor: string | null;
}

export interface WorkflowExecutionPage {
  readonly items: readonly WorkflowExecutionSummary[];
  readonly nextPageToken: string | null;
}

export interface WorkflowTimelineStep {
  readonly eventId: number;
  readonly stepKind: string;
  readonly name: string;
  readonly status: string;
  readonly attempt: number;
  readonly timestampUtc: string | null;
  readonly durationMs: number | null;
  readonly errorMessage: string | null;
}

export interface WorkflowBatchRecord {
  readonly entityKey: string;
  readonly recordId: string;
  readonly displayKey: string;
  readonly secondaryKey: string | null;
  readonly summary: string | null;
  readonly status: string | null;
  readonly deliveryStatus: string | null;
}

export const WorkflowPipelineStages = {
  INBOUND_PROCESS: 'INBOUND_PROCESS',
  INBOUND_PROCESS_OUTBOUND: 'INBOUND_PROCESS_OUTBOUND',
  PROCESS_OUTBOUND: 'PROCESS_OUTBOUND',
} as const;
export type WorkflowPipelineStagesValue =
  (typeof WorkflowPipelineStages)[keyof typeof WorkflowPipelineStages];

export const PipelineStageOutcomeKind = {
  DATA_PROCESSED: 'DATA_PROCESSED',
  NO_NEW_DATA: 'NO_NEW_DATA',
  UNCHANGED_SKIPPED: 'UNCHANGED_SKIPPED',
  DELIVERED: 'DELIVERED',
  PARTIAL: 'PARTIAL',
  FAILED: 'FAILED',
  RUNNING: 'RUNNING',
  NOT_APPLICABLE: 'NOT_APPLICABLE',
} as const;
export type PipelineStageOutcomeKindValue =
  (typeof PipelineStageOutcomeKind)[keyof typeof PipelineStageOutcomeKind];

export const PipelineStageId = {
  INBOUND: 'inbound',
  WORKFLOW: 'workflow',
  OUTBOUND: 'outbound',
} as const;
export type PipelineStageIdValue = (typeof PipelineStageId)[keyof typeof PipelineStageId];

export interface WorkflowStageSummary {
  readonly stageId: string;
  readonly label: string;
  readonly outcome: PipelineStageOutcomeKindValue;
  readonly headline: string;
  readonly detail: string | null;
  readonly recordCount: number;
}

export interface WorkflowRunPipelineSummary {
  readonly stagesShape: WorkflowPipelineStagesValue;
  readonly headline: string;
  readonly recordsFetched: number;
  readonly recordsProcessed: number;
  readonly recordsQuarantined: number;
  readonly recordsDelivered: number;
  readonly stages: readonly WorkflowStageSummary[];
}

export interface WorkflowExecutionDetail {
  readonly summary: WorkflowExecutionSummary;
  readonly steps: readonly WorkflowTimelineStep[];
  readonly historyTruncated: boolean;
  readonly totalHistoryLength: number;
  readonly traceId?: string | null;
  readonly correlationId?: string | null;
  readonly rawEvent?: DataRecordRawEventLineage | null;
  readonly quarantinedEvents?: readonly DataRecordRawEventLineage[];
  readonly deliveries?: readonly LineageDeliverySummary[];
  readonly batchRecords?: readonly WorkflowBatchRecord[];
  readonly batchRecordsTotal?: number;
  readonly recordsTabMode?: WorkflowRecordsTabModeValue;
  readonly traces?: readonly LineageTraceItem[];
  readonly pipelineSummary?: WorkflowRunPipelineSummary | null;
}

export interface WorkflowScheduleSummary {
  readonly scheduleId: string;
  readonly workflowType: string;
  readonly displayName?: string;
  readonly tags: readonly string[];
  readonly targetSummary?: string | null;
  readonly paused: boolean;
  readonly notes: string | null;
  readonly cadenceLabel: string;
  readonly nextActionUtc: string | null;
  readonly recentActionCount: number;
}

export interface WorkflowSchedulePage {
  readonly items: readonly WorkflowScheduleSummary[];
  readonly nextPageToken: string | null;
}

export interface WorkflowActionResult {
  readonly status: string;
  readonly resourceId: string;
  readonly auditLogId: string;
}

export interface NotificationInboxItem {
  readonly id: string;
  readonly eventType: string;
  readonly category: AlertCategoryValue;
  readonly severity: NotificationSeverityValue;
  readonly title: string;
  readonly body: string;
  readonly dedupKey: string;
  readonly sourceService: string;
  readonly traceId?: string | null;
  readonly correlationId: string | null;
  readonly deepLinkPath: string | null;
  readonly suppressedCount: number;
  readonly createdAt: string;
  readonly isRead: boolean;
  readonly readAt: string | null;
  readonly acknowledgedAt: string | null;
}

export interface NotificationInboxPage {
  readonly items: readonly NotificationInboxItem[];
  readonly total: number;
  readonly unreadCount: number;
}

export interface NotificationDeliveryItem {
  readonly id: string;
  readonly notificationId: string;
  readonly routeId: string | null;
  readonly routeName: string;
  readonly channel: NotificationChannelValue;
  readonly status: NotificationDeliveryStatusValue;
  readonly attemptCount: number;
  readonly httpStatus: number | null;
  readonly errorCode: string | null;
  readonly errorMessage: string | null;
  readonly externalMessageId: string | null;
  readonly lastAttemptAt: string | null;
  readonly deliveredAt: string | null;
  readonly createdAt: string;
}

export interface NotificationDeliveriesPage {
  readonly items: readonly NotificationDeliveryItem[];
  readonly total: number;
}

export interface NotificationRouteItem {
  readonly id: string;
  readonly name: string;
  readonly eventType: string;
  readonly channel: NotificationChannelValue;
  readonly minSeverity: NotificationSeverityValue;
  readonly targetAudiences: readonly string[];
  readonly endpointUrl: string | null;
  readonly secretRef: string | null;
  readonly hasSecretRef: boolean;
  readonly channelConfig: Readonly<Record<string, unknown>>;
  readonly cooldownSeconds: number;
  readonly nonSuppressible: boolean;
  readonly enabled: boolean;
  readonly createdAt: string | null;
  readonly updatedAt: string | null;
}

export interface UpsertNotificationRouteCommand {
  readonly routeId?: string;
  readonly name: string;
  readonly eventType: string;
  readonly channel: NotificationChannelValue;
  readonly minSeverity: NotificationSeverityValue;
  readonly targetAudiences?: readonly string[];
  readonly endpointUrl?: string | null;
  readonly secretRef?: string | null;
  readonly channelConfig?: Readonly<Record<string, unknown>>;
  readonly cooldownSeconds?: number;
  readonly nonSuppressible?: boolean;
  readonly enabled?: boolean;
}

export interface NotificationPreferenceItem {
  readonly eventType: string;
  readonly channel: NotificationChannelValue;
  readonly enabled: boolean;
  readonly updatedAt: string | null;
}

export interface RetryNotificationDeliveryResult {
  readonly deliveryId: string;
  readonly workflowId: string;
  readonly auditLogId: string;
}

export interface SendTestNotificationResult {
  readonly workflowId: string;
  readonly auditLogId: string;
}

export interface PolicyFieldOption {
  readonly value: string;
  readonly label: string;
}

export interface PolicyFieldSpec {
  readonly key: string;
  readonly label: string;
  readonly fieldType: PolicyFieldTypeValue;
  readonly section: string;
  readonly description: string;
  readonly required: boolean;
  readonly defaultValue: unknown;
  readonly minValue: number | null;
  readonly maxValue: number | null;
  readonly placeholder: string;
  readonly options: readonly PolicyFieldOption[];
}

export interface PolicyTypeDescriptor {
  readonly policyType: string;
  readonly displayName: string;
  readonly description: string;
  readonly category: string;
  readonly defaultConfig: Readonly<Record<string, unknown>>;
  readonly fields: readonly PolicyFieldSpec[];
}

export interface PolicyRecord {
  readonly id: string;
  readonly policyKey: string;
  readonly name: string;
  readonly policyType: string;
  readonly description: string;
  readonly scopeJson: Readonly<Record<string, unknown>>;
  readonly configJson: Readonly<Record<string, unknown>>;
  readonly version: number;
  readonly isActive: boolean;
  readonly updatedBy: string;
  readonly createdAtUtc: string;
  readonly updatedAtUtc: string;
}

export interface CreatePolicyCommand {
  readonly policyKey: string;
  readonly name: string;
  readonly policyType: string;
  readonly description?: string;
  readonly scopeJson?: Readonly<Record<string, unknown>>;
  readonly configJson: Readonly<Record<string, unknown>>;
  readonly isActive?: boolean;
  readonly reason: string;
}

export interface UpdatePolicyCommand {
  readonly policyId: string;
  readonly name?: string;
  readonly description?: string;
  readonly scopeJson?: Readonly<Record<string, unknown>>;
  readonly configJson?: Readonly<Record<string, unknown>>;
  readonly isActive?: boolean;
  readonly reason: string;
}

export interface OperationalCalendarEvent {
  readonly id: string;
  readonly eventDate: string;
  readonly kind: CalendarEventKindValue;
  readonly name: string;
  readonly scopeKey: string | null;
  readonly isActive: boolean;
  readonly createdAtUtc: string;
}

export interface CreateCalendarEventCommand {
  readonly eventDate: string;
  readonly kind: CalendarEventKindValue;
  readonly name: string;
  readonly scopeKey?: string | null;
  readonly isActive?: boolean;
  readonly reason: string;
}

export interface WebhookEventRoute {
  readonly id: string;
  readonly endpointId: string;
  readonly eventPattern: string;
  readonly payloadSemantic: WebhookPayloadSemanticValue;
  readonly dispatchMode: WebhookDispatchModeValue;
  readonly targetRef: string;
  readonly correlationKeyPath: string | null;
  readonly priority: number;
  readonly isActive: boolean;
  readonly createdAtUtc: string;
}

export interface WebhookEndpoint {
  readonly id: string;
  readonly endpointSlug: string;
  readonly ingressPath: string;
  readonly name: string;
  readonly description: string;
  readonly verificationStrategy: WebhookVerificationStrategyValue;
  readonly primarySecretRef: string | null;
  readonly secondarySecretRef: string | null;
  readonly allowedMtlsSubject: string | null;
  readonly secretRotatedAtUtc: string | null;
  readonly boundConnectionId: string | null;
  readonly isActive: boolean;
  readonly eventRoutes: readonly WebhookEventRoute[];
  readonly createdAtUtc: string;
  readonly updatedAtUtc: string;
}

export interface CreateWebhookEndpointCommand {
  readonly endpointSlug: string;
  readonly name: string;
  readonly verificationStrategy: WebhookVerificationStrategyValue;
  readonly primarySecretRef?: string | null;
  readonly allowedMtlsSubject?: string | null;
  readonly description?: string;
  readonly boundConnectionId?: string | null;
}

export interface UpdateWebhookEndpointCommand {
  readonly name?: string;
  readonly description?: string;
  readonly verificationStrategy?: WebhookVerificationStrategyValue;
  readonly primarySecretRef?: string | null;
  readonly allowedMtlsSubject?: string | null;
  readonly boundConnectionId?: string | null;
  readonly isActive?: boolean;
}

export interface RotateWebhookSecretCommand {
  readonly newPrimarySecretRef: string;
  readonly reason: string;
}

export interface CreateWebhookEventRouteCommand {
  readonly eventPattern: string;
  readonly payloadSemantic: WebhookPayloadSemanticValue;
  readonly dispatchMode: WebhookDispatchModeValue;
  readonly targetRef: string;
  readonly correlationKeyPath?: string | null;
  readonly priority?: number;
  readonly isActive?: boolean;
}

export interface WebhookRecentSample {
  readonly rawEventId: string;
  readonly traceId: string | null;
  readonly eventType: string;
  readonly matchStatus: WebhookSampleMatchStatusValue;
  readonly payloadBytes: number;
  readonly receivedAtUtc: string;
  readonly payloadPreview: string;
}
