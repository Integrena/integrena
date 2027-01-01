import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { WorkflowDefinitionPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('WorkflowDefinitionPage', () => {
  it('renders dedicated workflow tabs, data explorer reuse, bulk view, and header Trigger Now', async () => {
    const user = userEvent.setup();
    renderWithCockpit(
      <WorkflowDefinitionPage
        workflowType="platform.ConnectionEntitySyncWorkflow"
        onNavigate={vi.fn()}
      />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByText('Connection Entity Sync')).toBeInTheDocument();
    });
    expect(screen.getByText('master-data')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^Runs$/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^Data$/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Triggers & Schedules/i })).not.toBeInTheDocument();

    // Header Trigger Now and Pause appear because this workflow has 1 active schedule
    const triggerBtn = await screen.findByRole('button', { name: /Trigger Now/i });
    expect(screen.getByRole('button', { name: /^Pause$/i })).toBeInTheDocument();
    await user.click(triggerBtn);
    expect(await screen.findByText('Trigger Schedule Immediately')).toBeInTheDocument();
    await user.keyboard('{Escape}');

    // Runs tab renders runs locked to this workflowType
    expect(await screen.findByText('SAP IS-U → Meter Assets')).toBeInTheDocument();
    expect(screen.queryByText('Overdue Outage Escalation')).not.toBeInTheDocument();

    // Data tab defaults directly to Bulk view (Ingest Batches) first for bulk workflows
    await user.click(screen.getByRole('tab', { name: /^Data$/i }));
    await waitFor(() => {
      expect(screen.getByRole('button', { name: /Open Full Batches View/i })).toBeInTheDocument();
    });
  });

  it('renders connection sync workflow inside Workflows shell with Open Connection link', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDefinitionPage
        workflowType="platform.ConnectionEntitySyncWorkflow"
        connectionId="ig_con_local_sap_isu"
        entityId="ig_ent_local_meter_assets"
        onNavigate={onNavigate}
      />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getByRole('heading', { name: /SAP IS-U → Meter Assets/i })).toBeInTheDocument();
    });
    expect(screen.getByRole('tab', { name: /^Runs$/i })).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /^Data$/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Triggers & Schedules/i })).not.toBeInTheDocument();
    expect(await screen.findByRole('button', { name: /Trigger Now/i })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /^Pause$/i })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Open Connection/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/connections/$connectionId/entities/$entityId',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });
  });

  it('renders fail-closed Not Found alert for unknown workflowType', async () => {
    renderWithCockpit(
      <WorkflowDefinitionPage workflowType="energy.DoesNotExistWorkflow" onNavigate={vi.fn()} />,
      {
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    await waitFor(() => {
      expect(screen.getByText(/Workflow not found/i)).toBeInTheDocument();
    });
  });
});
