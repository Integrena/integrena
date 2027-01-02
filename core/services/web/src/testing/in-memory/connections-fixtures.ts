import {
  ConnectionAuthType,
  type ConnectionEntityConfig,
  ConnectionProtocol,
  type ConnectionProtocolValue,
  type ConnectionSpec,
  ConnectionStatus,
  ConnectionTestStatus,
  type ConnectorCatalogItem,
  DiscoveryStrategy,
  type OnboardingCapabilityProfile,
  PlatformConnectionCategory,
  ResourceInspectionKind,
  SyncFromWindow,
  SyncMode,
  type SyncRun,
  SyncRunStatus,
  SyncStrategy,
  SyncTriggerType,
} from '../../domain';

export function resolveSeedCapabilities(
  vendor: string,
  protocol: ConnectionProtocolValue,
): OnboardingCapabilityProfile {
  const norm = vendor.trim().toLowerCase();
  const catalogMatch = SEED_CONNECTOR_CATALOG.find((item) => item.vendor === norm);
  if (catalogMatch) return catalogMatch.capabilities;
  if (protocol === ConnectionProtocol.KAFKA) {
    return {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: false,
      supportsTopicInspection: true,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.TOPICS],
    };
  }
  if (protocol === ConnectionProtocol.SFTP) {
    return {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: false,
      supportsTopicInspection: false,
      supportsPathInspection: true,
      inspectionTabs: [ResourceInspectionKind.PATHS],
    };
  }
  if (protocol === ConnectionProtocol.WEBHOOK) {
    return {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: true,
      supportsTopicInspection: false,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.WEBHOOKS],
    };
  }
  return {
    discoveryStrategy:
      protocol === ConnectionProtocol.SOAP
        ? DiscoveryStrategy.SOAP
        : DiscoveryStrategy.GENERIC_REST,
    supportsEntityDiscovery: true,
    supportsWebhookIngress: true,
    supportsTopicInspection: false,
    supportsPathInspection: false,
    inspectionTabs: [ResourceInspectionKind.ENTITIES, ResourceInspectionKind.WEBHOOKS],
  };
}

export function createSeedConnections(): ConnectionSpec[] {
  return [
    {
      id: 'ig_con_local_sap_isu',
      slug: 'sap-isu-local',
      name: 'SAP IS-U Local Simulator',
      category: PlatformConnectionCategory.ERP,
      vendor: 'sap_isu',
      protocol: ConnectionProtocol.REST,
      endpointUrl: 'https://sap-isu.utility.internal/api',
      authType: ConnectionAuthType.OAUTH2_CC,
      secretRef: 'sap_isu_oauth',
      mtlsCertPath: null,
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: { environment: 'local' },
      lastTestedAtUtc: '2026-12-08T11:30:00Z',
      lastTestStatus: ConnectionTestStatus.HEALTHY,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:30:00Z',
    },
    {
      id: 'conn_lg_north',
      slug: 'lg-north-hes',
      name: 'Landis+Gyr Command Center (North)',
      category: 'HES',
      vendor: 'landis_gyr',
      protocol: ConnectionProtocol.SOAP,
      endpointUrl: 'https://hes-north.utility.internal:8443/multispeak',
      authType: ConnectionAuthType.MTLS,
      secretRef: null,
      mtlsCertPath: 'hes-north/client.crt',
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: {},
      lastTestedAtUtc: '2026-12-08T11:25:00Z',
      lastTestStatus: ConnectionTestStatus.HEALTHY,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:25:00Z',
    },
    {
      id: 'conn_oracle_mdm',
      slug: 'oracle-mdm-egress',
      name: 'Oracle Utilities MDM Egress',
      category: 'MDM',
      vendor: 'oracle_mdm',
      protocol: ConnectionProtocol.REST,
      endpointUrl: 'https://mdm.utility.internal/api/v2/intervals',
      authType: ConnectionAuthType.OAUTH2_CC,
      secretRef: 'oracle_mdm_oauth',
      mtlsCertPath: 'mdm/client.crt',
      status: ConnectionStatus.ACTIVE,
      publicConfigJson: {},
      lastTestedAtUtc: '2026-12-08T11:20:00Z',
      lastTestStatus: ConnectionTestStatus.UNREACHABLE,
      createdAtUtc: '2026-12-01T00:00:00Z',
      updatedAtUtc: '2026-12-08T11:20:00Z',
    },
  ];
}

export function createSeedEntities(): ConnectionEntityConfig[] {
  return [
    {
      id: 'ig_ent_local_meter_assets',
      connectionId: 'ig_con_local_sap_isu',
      sourceEntityName: 'MeterAssets',
      canonicalEntityType: 'METER_ASSET',
      isEnabled: true,
      syncMode: SyncMode.SCHEDULED,
      syncStrategy: SyncStrategy.INCREMENTAL,
      syncFrom: SyncFromWindow.ALL,
      syncFromAtUtc: null,
      scheduleInterval: '15m',
      temporalScheduleId: 'sync-sched-ig_con_local_sap_isu-ig_ent_local_meter_assets',
      entitySchema: {
        primary_key: 'meter_serial',
        cursor_field: 'updated_at_utc',
        fields: [
          { name: 'meter_serial', field_type: 'string', nullable: false },
          { name: 'service_point_id', field_type: 'string', nullable: true },
          { name: 'status', field_type: 'string', nullable: false },
        ],
      },
      checkpointCursor: '2026-12-08T11:00:00Z',
      totalRecordsSynced: 3,
      lastSyncedAtUtc: '2026-12-08T11:00:00Z',
      updatedAtUtc: '2026-12-08T11:00:00Z',
    },
  ];
}

export function createSeedRuns(): SyncRun[] {
  return [
    {
      id: 'ig_run_local_001',
      connectionEntityId: 'ig_ent_local_meter_assets',
      triggerType: SyncTriggerType.MANUAL,
      syncStrategy: SyncStrategy.INCREMENTAL,
      status: SyncRunStatus.COMPLETED,
      temporalWorkflowId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
      correlationId: 'sync:sap-isu-local:seed001',
      recordsFetched: 3,
      recordsSynced: 3,
      recordsFailed: 0,
      errorDetail: null,
      startedAtUtc: '2026-12-08T10:59:00Z',
      completedAtUtc: '2026-12-08T11:00:00Z',
    },
  ];
}

export const SEED_CONNECTOR_CATALOG: readonly ConnectorCatalogItem[] = [
  {
    vendor: 'landis_gyr',
    name: 'Landis+Gyr Command Center HES',
    category: 'HES',
    protocol: ConnectionProtocol.REST,
    description: 'Smart-meter interval extracts and on-demand reads.',
    defaultAuthType: ConnectionAuthType.MTLS,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.GENERIC_REST,
      supportsEntityDiscovery: true,
      supportsWebhookIngress: true,
      supportsTopicInspection: false,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.ENTITIES, ResourceInspectionKind.WEBHOOKS],
    },
    sampleEndpointUrl: 'http://localhost:9100/hes/landis-gyr',
  },
  {
    vendor: 'sap_isu',
    name: 'SAP IS-U / S/4HANA Utilities ERP',
    category: PlatformConnectionCategory.ERP,
    protocol: ConnectionProtocol.REST,
    description: 'Authoritative Meter Assets, Service Orders, and Work Orders.',
    defaultAuthType: ConnectionAuthType.OAUTH2_CC,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.ODATA,
      supportsEntityDiscovery: true,
      supportsWebhookIngress: true,
      supportsTopicInspection: false,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.ENTITIES, ResourceInspectionKind.WEBHOOKS],
    },
    sampleEndpointUrl: 'http://localhost:9100/cis/sap-isu',
  },
  {
    vendor: 'oracle_mdm',
    name: 'Oracle Utilities Meter Data Management',
    category: 'MDM',
    protocol: ConnectionProtocol.REST,
    description: 'Normalized Silver reading delivery and master meter directory.',
    defaultAuthType: ConnectionAuthType.OAUTH2_CC,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.CURATED_CATALOG,
      supportsEntityDiscovery: true,
      supportsWebhookIngress: true,
      supportsTopicInspection: false,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.ENTITIES, ResourceInspectionKind.WEBHOOKS],
    },
    sampleEndpointUrl: 'http://localhost:9100/mdm/oracle',
  },
  {
    vendor: 'kafka',
    name: 'Apache Kafka / Redpanda Broker',
    category: PlatformConnectionCategory.MESSAGING,
    protocol: ConnectionProtocol.KAFKA,
    description: 'Event streaming bus for HES telemetry, outage events, and MDM command topics.',
    defaultAuthType: ConnectionAuthType.SASL_SSL,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: false,
      supportsTopicInspection: true,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.TOPICS],
    },
    sampleEndpointUrl: 'redpanda:9092',
  },
  {
    vendor: 'sftp',
    name: 'SFTP File Drop Server',
    category: PlatformConnectionCategory.GATEWAY,
    protocol: ConnectionProtocol.SFTP,
    description: 'Batch CSV/XML file exchange for legacy CIS, billing, and meter drops.',
    defaultAuthType: ConnectionAuthType.BASIC,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: false,
      supportsTopicInspection: false,
      supportsPathInspection: true,
      inspectionTabs: [ResourceInspectionKind.PATHS],
    },
    sampleEndpointUrl: 'sftp://files.utility.internal:22/drops',
  },
  {
    vendor: 'webhook',
    name: 'Unified Inbound / Outbound Webhook',
    category: PlatformConnectionCategory.GATEWAY,
    protocol: ConnectionProtocol.WEBHOOK,
    description: 'HMAC/mTLS-authenticated push gateway for real-time data sync and commands.',
    defaultAuthType: ConnectionAuthType.HMAC,
    capabilities: {
      discoveryStrategy: DiscoveryStrategy.NONE,
      supportsEntityDiscovery: false,
      supportsWebhookIngress: true,
      supportsTopicInspection: false,
      supportsPathInspection: false,
      inspectionTabs: [ResourceInspectionKind.WEBHOOKS],
    },
    sampleEndpointUrl: 'https://api.utility.internal/api/v1/ingress/custom',
  },
];
