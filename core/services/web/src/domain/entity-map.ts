export interface GemCrosswalkEntry {
  readonly id: string;
  readonly groupId: string;
  readonly entityType: string;
  readonly canonicalRowId: string;
  readonly connectionId: string;
  readonly externalSystem: string;
  readonly externalEntity: string;
  readonly externalId: string;
  readonly naturalKey: string | null;
  readonly isOrigin: boolean;
  readonly lifecycleState: string;
  readonly matchStatus: string;
  readonly syncStatus: string;
  readonly lastOperation: string;
  readonly lastTraceId: string | null;
  readonly lastErrorCode: string | null;
  readonly lastErrorSummary: string | null;
  readonly lastSyncedAtUtc: string | null;
  readonly updatedAtUtc: string;
}

export interface EntityAppRecord {
  readonly id: string;
  readonly connectionId: string | null;
  readonly externalEntityId: string | null;
  readonly groupId: string | null;
  readonly isPrimary: boolean;
  readonly naturalKey: string;
  readonly lifecycleStatus: string;
  readonly recordLifecycleState: string;
  readonly fields: Readonly<Record<string, string | null>>;
  readonly updatedAtUtc: string | null;
}

export interface EntityFieldDiff {
  readonly fieldName: string;
  readonly hasDrift: boolean;
  readonly valuesByConnection: Readonly<Record<string, string | null>>;
}

export interface EntityGroupDetail {
  readonly groupId: string;
  readonly entityType: string;
  readonly naturalKey: string | null;
  readonly gemEntries: readonly GemCrosswalkEntry[];
  readonly appRecords: readonly EntityAppRecord[];
  readonly fieldDiffs: readonly EntityFieldDiff[];
}
