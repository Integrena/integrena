import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { EntityGroupDetail } from '../domain';
import { EntityCrossAppCard } from '../presentation/pages/record-detail/EntityCrossAppCard';
import { EntityFieldDiffTable } from '../presentation/pages/record-detail/EntityFieldDiffTable';
import { renderWithCockpit } from '../testing';

const SAMPLE_GROUP: EntityGroupDetail = {
  groupId: 'ig_grp_01J9CA100234',
  entityType: 'CONSUMER',
  naturalKey: 'CA-100234',
  gemEntries: [
    {
      id: 'ig_gem_sap_1',
      groupId: 'ig_grp_01J9CA100234',
      entityType: 'CONSUMER',
      canonicalRowId: 'ig_con_row_sap',
      connectionId: 'ig_con_sap_isu',
      externalSystem: 'sap_isu',
      externalEntity: 'Consumer',
      externalId: 'SAP-BP-101',
      naturalKey: 'CA-100234',
      isOrigin: true,
      lifecycleState: 'ACTIVE',
      matchStatus: 'MATCHED',
      syncStatus: 'SYNCED',
      lastOperation: 'UPDATE',
      lastTraceId: 'ig_trc_sync_sap_1',
      lastErrorCode: null,
      lastErrorSummary: null,
      lastSyncedAtUtc: '2026-12-31T10:00:00Z',
      updatedAtUtc: '2026-12-31T10:00:00Z',
    },
    {
      id: 'ig_gem_oms_1',
      groupId: 'ig_grp_01J9CA100234',
      entityType: 'CONSUMER',
      canonicalRowId: 'ig_con_row_oms',
      connectionId: 'ig_con_oms',
      externalSystem: 'oms',
      externalEntity: 'Customer',
      externalId: 'OMS-CUST-88',
      naturalKey: 'CA-100234',
      isOrigin: false,
      lifecycleState: 'ACTIVE',
      matchStatus: 'MATCHED',
      syncStatus: 'FAILED',
      lastOperation: 'UPDATE',
      lastTraceId: 'ig_trc_sync_oms_1',
      lastErrorCode: 'UPSTREAM_HTTP_503',
      lastErrorSummary: 'OMS outage endpoint returned 503.',
      lastSyncedAtUtc: null,
      updatedAtUtc: '2026-12-31T10:00:05Z',
    },
  ],
  appRecords: [],
  fieldDiffs: [
    {
      fieldName: 'phone',
      hasDrift: true,
      valuesByConnection: {
        ig_con_sap_isu: '+91-9876543210',
        ig_con_oms: '+91-9111111111',
      },
    },
    {
      fieldName: 'account_number',
      hasDrift: false,
      valuesByConnection: {
        ig_con_sap_isu: 'CA-100234',
        ig_con_oms: 'CA-100234',
      },
    },
  ],
};

describe('EntityCrossAppCard and EntityFieldDiffTable', () => {
  it('displays linked apps with 1-click trace jump and Replay button strictly on failed app', async () => {
    const onNavigate = vi.fn();
    const onReplay = vi.fn();
    renderWithCockpit(
      <EntityCrossAppCard
        group={SAMPLE_GROUP}
        canReplay
        onReplayEntry={onReplay}
        onNavigate={onNavigate}
      />,
    );

    expect(screen.getByText('Cross-App Identity Map (2 apps)')).toBeInTheDocument();
    expect(screen.getByText('SAP-BP-101')).toBeInTheDocument();
    expect(screen.getByText('OMS-CUST-88')).toBeInTheDocument();
    expect(screen.getByText('Destination app temporarily unavailable')).toBeInTheDocument();
    expect(screen.getByText('OMS outage endpoint returned 503.')).toBeInTheDocument();
    expect(screen.queryByText(/UPSTREAM_HTTP_503/)).not.toBeInTheDocument();

    const replayButtons = screen.getAllByRole('button', { name: /Replay App/i });
    expect(replayButtons).toHaveLength(1);

    const user = userEvent.setup();
    await user.click(replayButtons[0]!);
    expect(onReplay).toHaveBeenCalledWith(SAMPLE_GROUP.gemEntries[1]);

    const traceButtons = screen.getAllByRole('button', { name: /Trace/i });
    await user.click(traceButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({ to: '/lineage', q: 'ig_trc_sync_sap_1' });
  });

  it('renders side-by-side canonical field comparison and flags drifted fields', () => {
    renderWithCockpit(
      <EntityFieldDiffTable
        gemEntries={SAMPLE_GROUP.gemEntries}
        fieldDiffs={SAMPLE_GROUP.fieldDiffs}
      />,
    );

    expect(screen.getByText('Cross-App Field Comparison')).toBeInTheDocument();
    expect(screen.getByText(/1 field currently differ/i)).toBeInTheDocument();
    expect(screen.getByText('Drift')).toBeInTheDocument();
    expect(screen.getByText('+91-9876543210')).toBeInTheDocument();
    expect(screen.getByText('+91-9111111111')).toBeInTheDocument();
  });
});
