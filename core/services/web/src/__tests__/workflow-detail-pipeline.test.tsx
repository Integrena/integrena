import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability, WorkflowExecutionStatus } from '../domain';
import { WorkflowDetailPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('WorkflowDetailPage 3-Stage Pipeline Inspector', () => {
  it('opens directly on Inbound payloads, switches cleanly across Process and Outbound on the stepper, and opens Data records', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    // Failed outbound runs land directly on Outbound; Inbound and Process remain cleanly separated on the stepper.
    expect(await screen.findByRole('tab', { name: /Outbound.*step 3/i })).toHaveAttribute(
      'aria-selected',
      'true',
    );
    expect(screen.getByRole('heading', { name: 'Request Sent' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Destination Response' })).toBeInTheDocument();

    // Inbound tab cleanly separates Request Received & Response Returned with collapsed Technical Details.
    await user.click(screen.getByRole('tab', { name: /Inbound.*step 1/i }));
    expect(await screen.findByRole('heading', { name: 'Request Received' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Response Returned' })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Technical Details/i })).toHaveAttribute(
      'aria-expanded',
      'false',
    );

    // Process tab keeps Technical Details collapsed until expanded.
    await user.click(screen.getByRole('tab', { name: /Process.*step 2/i }));
    const techToggle = await screen.findByRole('button', { name: /Technical Details/i });
    expect(techToggle).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByText(/Execution Timeline/i)).not.toBeInTheDocument();
    await user.click(techToggle);
    expect(await screen.findByText(/Execution Timeline/i)).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Synced Records \(1\)/i }));
    expect(await screen.findByText('MTR-LG-100001')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /^Open$/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/$workflowId/records/$entityKey/$recordId',
      workflowId: 'outage-esc:FDR-NORTH-12',
      entityKey: 'meter_events',
      recordId: 'ig_mev_001',
    });
  });

  it('navigates back to the parent workflow page instead of the top-level workflows list', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    const backBtn = await screen.findByRole('button', {
      name: /Back to Overdue Outage Escalation/i,
    });
    await user.click(backBtn);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
      tab: 'runs',
    });
  });

  it('keeps run and record navigation strictly inside Connections when connectionScope is set', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage
        workflowId="outage-esc:FDR-NORTH-12"
        connectionScope={{ connectionId: 'ig_con_1', entityId: 'ig_ent_1' }}
        onNavigate={onNavigate}
      />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    await user.click(await screen.findByRole('tab', { name: /Synced Records \(1\)/i }));
    await user.click(await screen.findByRole('button', { name: /^Open$/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      workflowId: 'outage-esc:FDR-NORTH-12',
      recordId: 'ig_mev_001',
    });

    const backBtn = await screen.findByRole('button', { name: /Back to Entity/i });
    await user.click(backBtn);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
    });
  });

  it('surfaces PARTIAL status and quarantined inbound webhooks under Quarantine tab', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();
    vi.spyOn(repo, 'getWorkflowDetail').mockResolvedValue({
      ok: true,
      value: {
        summary: {
          workflowId: 'ig_run_stream_partial_1',
          runId: 'ig_trc_batch_1',
          workflowType: 'StreamDirectWebhookSync',
          displayName: 'Stream Direct Webhook Sync',
          tags: [],
          triggerLabel: 'Webhook',
          targetSummary: 'SAP IS-U',
          status: WorkflowExecutionStatus.PARTIAL,
          taskQueue: 'stream-direct',
          startTimeUtc: '2026-06-01T12:00:00Z',
          closeTimeUtc: '2026-06-01T12:00:01Z',
          executionDurationMs: 180,
          historyLength: 0,
        },
        steps: [],
        historyTruncated: false,
        totalHistoryLength: 0,
        traceId: 'ig_trc_batch_1',
        correlationId: 'ig_trc_batch_1',
        rawEvent: {
          id: 'ig_raw_event_1',
          sourceSystem: 'gridtwin-sap-isu-realtime',
          eventType: 'consumer.updated',
          status: 'NORMALIZED',
          quarantineReasonCode: null,
          payloadSha256: 'a'.repeat(64),
          payloadBytes: 512,
          bronzeUri: null,
          traceId: 'ig_trc_batch_1',
          receivedAtUtc: '2026-06-01T12:00:00Z',
          requestPayloadJson: { account_number: 'ACCT-100', full_name: 'Ada Lovelace' },
        },
        quarantinedEvents: [
          {
            id: 'ig_raw_poison_1',
            sourceSystem: 'gridtwin-sap-isu-realtime',
            eventType: 'consumer.updated',
            status: 'QUARANTINED',
            quarantineReasonCode: 'MISSING_CONSUMER_KEYS',
            payloadSha256: 'b'.repeat(64),
            payloadBytes: 84,
            bronzeUri: null,
            traceId: 'ig_trc_poison_1',
            receivedAtUtc: '2026-06-01T12:00:00Z',
            requestPayloadJson: { account_number: 'ACCT-BAD', full_name: '' },
            responsePayloadJson: {
              error_code: 'MISSING_CONSUMER_KEYS',
              error: 'Consumer record requires non-empty account_number and full_name.',
              remediation_hint: 'Include account_number and full_name fields.',
              record_key: 'ACCT-BAD',
            },
          },
        ],
        deliveries: [],
        batchRecords: [],
        batchRecordsTotal: 0,
        traces: [],
      },
    });

    renderWithCockpit(
      <WorkflowDetailPage workflowId="ig_run_stream_partial_1" onNavigate={vi.fn()} />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    expect(await screen.findByText('PARTIAL')).toBeInTheDocument();
    const qTab = await screen.findByRole('tab', { name: /Quarantine \(1\)/i });
    await user.click(qTab);
    expect(await screen.findByText('Quarantined Inbound Events (1)')).toBeInTheDocument();
    expect(screen.getByText('MISSING_CONSUMER_KEYS')).toBeInTheDocument();
    expect(
      screen.getByText('Consumer record requires non-empty account_number and full_name.'),
    ).toBeInTheDocument();
  });

  it('renders 2-step INBOUND_PROCESS with plain-English no-new-data summary and collapsed technical details', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();
    const baseLineage = await repo.searchLineage('corr-so-empty');
    if (baseLineage.ok) {
      vi.spyOn(repo, 'searchLineage').mockResolvedValue({
        ok: true,
        value: {
          ...baseLineage.value,
          matchedRecords: [],
          relatedRecords: [],
          rawEvents: [],
          deliveries: [],
          gemEntries: [],
          traces: [],
          workflowLinks: [],
        },
      });
    }
    vi.spyOn(repo, 'getWorkflowDetail').mockResolvedValue({
      ok: true,
      value: {
        summary: {
          workflowId: 'sync:ig_con_sap:ig_ent_so:1',
          runId: 'run-so-empty',
          workflowType: 'platform.ConnectionEntitySyncWorkflow',
          displayName: 'SAP IS-U → ServiceOrders',
          tags: ['connection-sync'],
          triggerLabel: 'Scheduled',
          targetSummary: 'SAP IS-U',
          status: WorkflowExecutionStatus.COMPLETED,
          taskQueue: 'default',
          startTimeUtc: '2026-12-29T10:00:00Z',
          closeTimeUtc: '2026-12-29T10:00:01Z',
          executionDurationMs: 420,
          historyLength: 14,
          recordsSummary: 'No new data',
        },
        steps: [
          {
            eventId: 5,
            stepKind: 'ACTIVITY',
            name: 'sync_connection_entity_activity',
            status: 'COMPLETED',
            attempt: 1,
            timestampUtc: '2026-12-29T10:00:00Z',
            durationMs: 300,
            errorMessage: null,
          },
        ],
        historyTruncated: false,
        totalHistoryLength: 14,
        traceId: null,
        correlationId: 'corr-so-empty',
        rawEvent: null,
        quarantinedEvents: [],
        deliveries: [],
        batchRecords: [],
        batchRecordsTotal: 0,
        traces: [],
        pipelineSummary: {
          stagesShape: 'INBOUND_PROCESS',
          headline: 'No new data fetched — source returned 0 changes since the previous sync.',
          recordsFetched: 0,
          recordsProcessed: 0,
          recordsQuarantined: 0,
          recordsDelivered: 0,
          stages: [
            {
              stageId: 'inbound',
              label: 'Inbound',
              outcome: 'NO_NEW_DATA',
              headline: 'No new data fetched',
              detail: 'Polled source successfully — 0 new or updated records since the last sync.',
              recordCount: 0,
            },
            {
              stageId: 'workflow',
              label: 'Process',
              outcome: 'NO_NEW_DATA',
              headline: 'Up to date · 0 processed',
              detail: 'Canonical catalog is already up to date with the source.',
              recordCount: 0,
            },
          ],
        },
      },
    });

    renderWithCockpit(
      <WorkflowDetailPage workflowId="sync:ig_con_sap:ig_ent_so:1" onNavigate={vi.fn()} />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    expect(
      await screen.findByText(
        'No new data fetched — source returned 0 changes since the previous sync.',
      ),
    ).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Inbound.*step 1, completed/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Process.*step 2, completed/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Outbound/i })).not.toBeInTheDocument();

    const techToggle = screen.getByRole('button', { name: /Technical Details/i });
    expect(techToggle).toHaveAttribute('aria-expanded', 'false');
    expect(screen.queryByText(/Execution Timeline/i)).not.toBeInTheDocument();

    await user.click(techToggle);
    expect(techToggle).toHaveAttribute('aria-expanded', 'true');
    expect(await screen.findByText(/Execution Timeline/i)).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Inbound.*step 1/i }));
    expect(
      await screen.findByText(
        'Polled source successfully — 0 new or updated records since the last sync.',
      ),
    ).toBeInTheDocument();

    // Empty Synced Records (0) and Quarantine (0) tabs are hidden so Support sees zero dead tabs.
    expect(screen.queryByRole('tab', { name: /Synced Records/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Quarantine/i })).not.toBeInTheDocument();
  });
});
