import fs from 'node:fs';
import path from 'node:path';
import { describe, expect, it } from 'vitest';

const WEB_SRC_ROOT = path.resolve(__dirname, '..');

function collectTsFiles(dir: string): string[] {
  const results: string[] = [];
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectTsFiles(fullPath));
    } else if (entry.name.endsWith('.ts') || entry.name.endsWith('.tsx')) {
      results.push(fullPath);
    }
  }
  return results;
}

describe('Layer-1 Web Platform Purity Guards', () => {
  it('forbids vertical energy/utility identifiers in app, ports, routes, and core domain enums', () => {
    const guardedDirs = ['app', 'ports', 'routes', 'domain', 'adapters/http/schemas'];
    const forbiddenTokens = [
      'VITE_UTILITY_ID',
      'utility-cell',
      'sap-isu.utility.internal',
      'hes.utility.internal',
      'files.utility.internal',
      'oracle-mdm',
      'MeterEventCategory',
      'MeterEventSeverity',
      'MeterEventStatus',
      'QuarantineReasonCode',
      'CanonicalSyncEntityType =',
      'KnownDataEntityKey',
      'obis-codes',
      'profile-reads',
      'ObisCatalog',
    ];

    const violations: string[] = [];
    for (const relDir of guardedDirs) {
      const files = collectTsFiles(path.join(WEB_SRC_ROOT, relDir));
      for (const filePath of files) {
        const text = fs.readFileSync(filePath, 'utf-8');
        const relPath = path.relative(WEB_SRC_ROOT, filePath);
        for (const token of forbiddenTokens) {
          if (text.includes(token)) {
            violations.push(`${relPath} contains forbidden vertical token "${token}"`);
          }
        }
      }
    }

    expect(violations).toEqual([]);
  });

  it('keeps Data Explorer, Command Palette, and Create Connection free of vertical hardcoding', () => {
    const guardedFiles = [
      path.join(WEB_SRC_ROOT, 'routes/_cockpit/explorer.index.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/DataExplorerPage.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/connections/entity/EntityDataTab.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/EntityRecordsGrid.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/entity-records-columns.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/entity-catalog-lookup.ts'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/VisualPipelineCard.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/pipeline/WorkflowStageView.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/shared/OpsCommandPalette.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/BatchesPage.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/HealthOverviewPage.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/lineage/LineageRecordsSection.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/record-detail/record-detail-helpers.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/CreateConnectionPage.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/connections/ConnectionSpecSection.tsx'),
      path.join(WEB_SRC_ROOT, 'presentation/pages/connections/ConnectionAuthSection.tsx'),
    ];
    for (const filePath of guardedFiles) {
      const text = fs.readFileSync(filePath, 'utf-8');
      expect(text).not.toContain('KnownDataEntityKey');
      expect(text).not.toContain('METER_ASSETS');
      expect(text).not.toContain('INTERVAL_READINGS');
      expect(text).not.toContain('METER_EVENTS');
      expect(text).not.toContain('sap_isu');
      expect(text).not.toContain('utility.internal');
    }
  });

  it('forbids vertical energy field leakage in health and lineage HTTP schemas and clients', () => {
    const guardedContractFiles = [
      path.join(WEB_SRC_ROOT, 'adapters/http/schemas/operations.ts'),
      path.join(WEB_SRC_ROOT, 'adapters/http/clients/operations-client.ts'),
      path.join(WEB_SRC_ROOT, 'adapters/http/clients/deliveries-lineage-client.ts'),
    ];
    const forbiddenFields = [
      'utility_id',
      'interval_completeness_pct',
      'open_meter_events',
      'escalated_meter_events',
      'active_extraction_jobs',
      'hes_binding',
      'meter_asset',
    ];
    const violations: string[] = [];
    for (const filePath of guardedContractFiles) {
      const text = fs.readFileSync(filePath, 'utf-8');
      const relPath = path.relative(WEB_SRC_ROOT, filePath);
      for (const field of forbiddenFields) {
        if (text.includes(field)) {
          violations.push(`${relPath} contains forbidden Energy field "${field}"`);
        }
      }
    }
    expect(violations).toEqual([]);
  });
});
