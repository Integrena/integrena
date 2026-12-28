import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability, WorkflowExecutionStatus } from '../domain';
import { WorkflowDetailPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('WorkflowDetailPage 3-Stage Pipeline Inspector', () => {
  it('switches WorkflowDetailPage between 3-stage Pipeline stepper and clickable Records tab', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    await waitFor(() => {
      expect(screen.getByRole('tab', { name: /1\. Inbound/i })).toBeInTheDocument();
    });

    await user.click(screen.getByRole('tab', { name: /1\. Inbound/i }));
    expect(await screen.findByText('Inbound Event Overview')).toBeInTheDocument();
    expect(screen.getByText('Inbound Payloads (What We Received & Response)')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /2\. Workflow/i }));
    expect(await screen.findByText(/Execution Timeline/i)).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /3\. Outbound/i }));
    expect(await screen.findByText('Outbound Delivery Overview')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: /Data \(1\)/i }));
    expect(await screen.findByText('MTR-LG-100001')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Inspect/i }));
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

    await user.click(await screen.findByRole('tab', { name: /Data \(1\)/i }));
    await user.click(await screen.findByRole('button', { name: /Inspect/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId/runs/$workflowId/records/$recordId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      workflowId: 'outage-esc:FDR-NORTH-12',
      recordId: 'ig_mev_001',
    });

    const backBtn = await screen.findByRole('button', { name: /Back to Entity Runs/i });
    await user.click(backBtn);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
      tab: 'runs',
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
          id: 'ig_raw_rollup_1',
          sourceSystem: 'gridtwin-sap-isu-realtime',
          eventType: 'webhook.micro_batch',
          status: 'QUARANTINED',
          quarantineReasonCode: 'PARTIAL_BATCH_QUARANTINED',
          payloadSha256: 'a'.repeat(64),
          payloadBytes: 512,
          bronzeUri: null,
          traceId: 'ig_trc_batch_1',
          receivedAtUtc: '2026-06-01T12:00:00Z',
          requestPayloadJson: { event_count: 3, quarantined_count: 1, events: [] },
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
});
