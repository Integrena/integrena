import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import type { ListConnectionEntityRecordsParams, ListEntityInboundEventsParams } from '../ports';
import {
  ExecutionEngine,
  SyncMode,
  SyncRunStatus,
  SyncStrategy,
  SyncTriggerType,
} from '../domain';
import { EntityDetailPage, RecordDetailPage } from '../presentation/pages';
import { cockpitTargetToHref, parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

class RecordingEntityRecordsRepository extends InMemoryOpsCockpitRepository {
  public readonly listConnCalls: ListConnectionEntityRecordsParams[] = [];
  public readonly connDetailCalls: Array<{
    readonly connectionId: string;
    readonly entityId: string;
    readonly recordId: string;
    readonly hasSignal: boolean;
  }> = [];
  public readonly explorerDetailCalls: Array<{
    readonly entityKey: string;
    readonly recordId: string;
  }> = [];

  public override async listConnectionEntityRecords(
    params: ListConnectionEntityRecordsParams,
  ): ReturnType<InMemoryOpsCockpitRepository['listConnectionEntityRecords']> {
    this.listConnCalls.push(params);
    return super.listConnectionEntityRecords(params);
  }

  public override async getConnectionEntityRecordDetail(
    connectionId: string,
    entityId: string,
    recordId: string,
    signal?: AbortSignal,
  ): ReturnType<InMemoryOpsCockpitRepository['getConnectionEntityRecordDetail']> {
    this.connDetailCalls.push({
      connectionId,
      entityId,
      recordId,
      hasSignal: signal instanceof AbortSignal,
    });
    return super.getConnectionEntityRecordDetail(connectionId, entityId, recordId);
  }

  public override async getDataEntityRecordDetail(
    entityKey: string,
    recordId: string,
  ): ReturnType<InMemoryOpsCockpitRepository['getDataEntityRecordDetail']> {
    this.explorerDetailCalls.push({ entityKey, recordId });
    return super.getDataEntityRecordDetail(entityKey, recordId);
  }
}

describe('EntityDetailPage', () => {
  it('renders 4-tab EntityDetailPage scoped to connection data', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('MeterAssets')).toBeInTheDocument();
    expect(await screen.findByText('M-100')).toBeInTheDocument();
    expect(screen.queryByText('M-200')).not.toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: /Schema/ }));
    expect((await screen.findAllByText('meter_serial')).length).toBeGreaterThanOrEqual(2);
    expect(screen.getAllByText('Primary Key').length).toBeGreaterThanOrEqual(1);

    await user.click(screen.getByRole('tab', { name: /^Runs \(/ }));
    expect(await screen.findByText('ig_run_local_001')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /View pipeline and data for run ig_run_local_001/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
      workflowId: 'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
    });

    await user.click(screen.getByRole('tab', { name: /Settings & Watermark/ }));
    expect(await screen.findByText('1. Initial Load (Historical Backfill)')).toBeInTheDocument();
    expect(screen.getByText('2. Ongoing Sync (New Data)')).toBeInTheDocument();
    expect(screen.getByText('Sync Watermark')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Run Full Refresh Once' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Remove Entity' })).toBeInTheDocument();
  });

  it('navigates within connection entity route on record click and returns from connection-scoped detail', async () => {
    const repo = new RecordingEntityRecordsRepository();
    const onNavigate = vi.fn();

    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    const user = userEvent.setup();
    const meterCell = await screen.findByText('M-100');
    await user.click(meterCell);

    expect(repo.listConnCalls.length).toBeGreaterThanOrEqual(1);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/records/$recordId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
      recordId: 'ig_mtr_01J9MTR0001',
    });

    const onDetailNavigate = vi.fn();
    renderWithCockpit(
      <RecordDetailPage
        recordId="ig_mtr_01J9MTR0001"
        connectionScope={{
          connectionId: 'ig_con_local_sap_isu',
          entityId: 'ig_ent_local_meter_assets',
          entityLabel: 'MeterAssets',
        }}
        onNavigate={onDetailNavigate}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('Identity Crosswalk (1)')).toBeInTheDocument();
    expect(repo.connDetailCalls).toEqual([
      {
        connectionId: 'ig_con_local_sap_isu',
        entityId: 'ig_ent_local_meter_assets',
        recordId: 'ig_mtr_01J9MTR0001',
        hasSignal: true,
      },
    ]);
    expect(repo.explorerDetailCalls).toHaveLength(0);

    await user.click(screen.getByRole('button', { name: /Back to MeterAssets/ }));
    expect(onDetailNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });

    const target = {
      to: '/connections/$connectionId/entities/$entityId/records/$recordId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      recordId: 'ig_rec_1',
    } as const;
    const href = cockpitTargetToHref(target);
    expect(href).toBe('/connections/ig_con_1/entities/ig_ent_1/records/ig_rec_1');
    expect(parseCockpitDeepLink(href)).toEqual(target);

    expect(cockpitTargetToHref({ to: '/connections', tab: 'active' })).toBe(
      '/connections?tab=active',
    );
    expect(parseCockpitDeepLink('/connections?tab=active')).toEqual({
      to: '/connections',
      tab: 'active',
    });
    expect(
      cockpitTargetToHref({ to: '/connections/$connectionId', connectionId: 'c1', tab: 'entities' }),
    ).toBe('/connections/c1?tab=entities');
    expect(parseCockpitDeepLink('/connections/c1?tab=entities')).toEqual({
      to: '/connections/$connectionId',
      connectionId: 'c1',
      tab: 'entities',
    });

    await user.click(screen.getByRole('button', { name: /Back to SAP IS-U Local Simulator/ }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId',
      connectionId: 'ig_con_local_sap_isu',
      tab: 'entities',
    });
  });

  it('opens STREAM_DIRECT webhook runs using sync_run_id when temporalWorkflowId is null', async () => {
    class StreamDirectRunRepository extends InMemoryOpsCockpitRepository {
      public override async listEntityRuns(
        connectionId: string,
        entityId: string,
      ): ReturnType<InMemoryOpsCockpitRepository['listEntityRuns']> {
        const existing = await super.listEntityRuns(connectionId, entityId);
        if (!existing.ok) return existing;
        return {
          ok: true,
          value: [
            {
              id: 'ig_run_stream_direct_001',
              connectionEntityId: 'ig_ent_local_meter_assets',
              triggerType: SyncTriggerType.WEBHOOK,
              correlationId: 'corr-wh-stream-1',
              traceId: 'ig_trc_wh_stream_1',
              status: SyncRunStatus.COMPLETED,
              syncStrategy: SyncStrategy.INCREMENTAL,
              executionEngine: ExecutionEngine.STREAM_DIRECT,
              temporalWorkflowId: null,
              recordsFetched: 12,
              recordsSynced: 12,
              recordsFailed: 0,
              errorDetail: null,
              startedAtUtc: '2026-12-28T10:00:00Z',
              completedAtUtc: '2026-12-28T10:00:01Z',
            },
            ...existing.value,
          ],
        };
      }
    }
    const repo = new StreamDirectRunRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    const user = userEvent.setup();
    await user.click(await screen.findByRole('tab', { name: /^Runs \(/ }));
    await user.click(
      await screen.findByRole('button', {
        name: /View pipeline and data for run ig_run_stream_direct_001/i,
      }),
    );
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/runs/$workflowId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
      workflowId: 'ig_run_stream_direct_001',
    });
  });

  it('renders Inbound Events and Quarantine tabs without Runs tab for WEBHOOK entities', async () => {
    class WebhookEntityRepository extends InMemoryOpsCockpitRepository {
      public readonly runsCalls: string[] = [];

      public override async getConnectionDetail(
        connectionId: string,
      ): ReturnType<InMemoryOpsCockpitRepository['getConnectionDetail']> {
        const res = await super.getConnectionDetail(connectionId);
        if (!res.ok) return res;
        return {
          ok: true,
          value: {
            ...res.value,
            entities: res.value.entities.map((ent) =>
              ent.id === 'ig_ent_local_meter_assets'
                ? { ...ent, syncMode: SyncMode.WEBHOOK }
                : ent,
            ),
          },
        };
      }

      public override async listEntityRuns(
        connectionId: string,
        entityId: string,
      ): ReturnType<InMemoryOpsCockpitRepository['listEntityRuns']> {
        this.runsCalls.push(`${connectionId}:${entityId}`);
        return super.listEntityRuns(connectionId, entityId);
      }

      public override async listEntityInboundEvents(
        params: ListEntityInboundEventsParams,
      ): ReturnType<InMemoryOpsCockpitRepository['listEntityInboundEvents']> {
        const all = [
          {
            id: 'ig_raw_wh_bad',
            sourceSystem: 'sap-isu-realtime',
            eventType: 'consumer.updated',
            status: 'QUARANTINED',
            quarantineReasonCode: 'MISSING_CONSUMER_KEYS',
            payloadSha256: 'b'.repeat(64),
            payloadBytes: 84,
            bronzeUri: null,
            traceId: 'ig_trc_wh_bad',
            receivedAtUtc: '2026-12-28T10:01:00Z',
            requestPayloadJson: { account_number: 'ACCT-BAD', full_name: '' },
            responsePayloadJson: {
              error_code: 'MISSING_CONSUMER_KEYS',
              error: 'full_name required',
              remediation_hint: 'Supply full_name',
              record_key: 'ACCT-BAD',
            },
          },
          {
            id: 'ig_raw_wh_ok',
            sourceSystem: 'sap-isu-realtime',
            eventType: 'consumer.updated',
            status: 'NORMALIZED',
            quarantineReasonCode: null,
            payloadSha256: 'a'.repeat(64),
            payloadBytes: 112,
            bronzeUri: null,
            traceId: 'ig_trc_wh_ok',
            receivedAtUtc: '2026-12-28T10:00:00Z',
            requestPayloadJson: { account_number: 'ACCT-100', full_name: 'Ada Lovelace' },
            responsePayloadJson: null,
          },
        ];
        const filtered = params.status ? all.filter((ev) => ev.status === params.status) : all;
        return {
          ok: true,
          value: {
            items: filtered,
            totalCount: filtered.length,
            quarantinedCount: 1,
          },
        };
      }
    }

    const repo = new WebhookEntityRepository();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <EntityDetailPage
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      { repository: repo },
    );

    expect(await screen.findByRole('tab', { name: /Inbound Events \(2\)/ })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Quarantine \(1\)/ })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /^Runs \(/ })).not.toBeInTheDocument();
    expect(screen.getByText('Stream Status')).toBeInTheDocument();
    expect(screen.getByText('Live')).toBeInTheDocument();
    expect(screen.getByText('1 quarantined')).toBeInTheDocument();
    expect(repo.runsCalls).toHaveLength(0);

    const user = userEvent.setup();
    await user.click(screen.getByRole('tab', { name: /Inbound Events \(2\)/ }));
    expect(await screen.findByText('ig_trc_wh_ok')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /ig_trc_wh_ok/ }));
    await user.click(await screen.findByRole('button', { name: /Open Pipeline/ }));
    expect(onNavigate).toHaveBeenCalledWith({ to: '/lineage', q: 'ig_trc_wh_ok' });

    await user.click(screen.getByRole('tab', { name: /Quarantine \(1\)/ }));
    expect(await screen.findByText('Quarantined Inbound Events (1)')).toBeInTheDocument();
    expect(screen.getByText('full_name required')).toBeInTheDocument();
  });
});
