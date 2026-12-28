import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { WorkflowDetailPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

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
});
