import { err } from '@integrena/ui/network';
import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { WorkflowDetailPage, WorkflowsPage } from '../presentation/pages';
import {
  buildWorkflowDefinitionTarget,
  computeViewportPageSize,
  parseCockpitDeepLink,
} from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

class FailingWorkflowsRepository extends InMemoryOpsCockpitRepository {
  public override async listWorkflowCatalog(): ReturnType<
    InMemoryOpsCockpitRepository['listWorkflowCatalog']
  > {
    return err({
      status: 503,
      code: 'SERVER_ERROR',
      serverCode: 'TEMPORAL_UNAVAILABLE',
      message: 'Temporal Server unreachable.',
    });
  }
}

describe('parseCockpitDeepLink', () => {
  it('parses internal deep links with query parameters', () => {
    expect(parseCockpitDeepLink('/explorer?entityKey=meter_events&q=FDR-NORTH-12')).toEqual({
      to: '/explorer',
      entityKey: 'meter_events',
      q: 'FDR-NORTH-12',
    });
    expect(parseCockpitDeepLink('/quarantine?batchId=ig_bat_001')).toEqual({
      to: '/quarantine',
      batchId: 'ig_bat_001',
    });
    expect(parseCockpitDeepLink('/explorer?entityKey=meter_assets&q=MTR-1')).toEqual({
      to: '/explorer',
      entityKey: 'meter_assets',
      q: 'MTR-1',
    });
    expect(parseCockpitDeepLink('/explorer/meter_assets/MTR-99')).toEqual({
      to: '/explorer/$entityKey/$recordId',
      entityKey: 'meter_assets',
      recordId: 'MTR-99',
    });
    expect(parseCockpitDeepLink('/workflows/sync%2Fsap%2F001')).toEqual({
      to: '/workflows/$workflowId',
      workflowId: 'sync/sap/001',
    });
    expect(
      parseCockpitDeepLink('/workflows/definitions/energy.OutageEscalationSweepWorkflow'),
    ).toEqual({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
    });
    expect(
      parseCockpitDeepLink(
        '/workflows/definitions/platform.ConnectionEntitySyncWorkflow?connectionId=ig_con_1&entityId=ig_ent_1',
      ),
    ).toEqual({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'platform.ConnectionEntitySyncWorkflow',
      connectionId: 'ig_con_1',
      entityId: 'ig_ent_1',
    });
    expect(
      buildWorkflowDefinitionTarget(
        'platform.ConnectionEntitySyncWorkflow',
        'sync:ig_con_local_sap_isu:ig_ent_local_meter_assets:seed',
      ),
    ).toEqual({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'platform.ConnectionEntitySyncWorkflow',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });
    expect(
      buildWorkflowDefinitionTarget(
        'platform.ConnectionEntitySyncWorkflow',
        'tenant-a:sync:ig_con_local_sap_isu:ig_ent_local_meter_assets-2026-12-26T10:00:00Z',
      ),
    ).toEqual({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'platform.ConnectionEntitySyncWorkflow',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });
    expect(
      buildWorkflowDefinitionTarget('energy.OutageEscalationSweepWorkflow', 'outage-esc:FDR-01'),
    ).toEqual({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
    });
  });

  it('rejects external origins and malformed percent-encoding without throwing', () => {
    expect(parseCockpitDeepLink('https://evil.example/outages')).toBeNull();
    expect(parseCockpitDeepLink('//evil.example/outages')).toBeNull();
    expect(parseCockpitDeepLink('/workflows/100%/run')).toBeNull();
    expect(parseCockpitDeepLink('/connections/%E0%A4%A')).toBeNull();
  });
});

describe('WorkflowsPage', () => {
  it('renders solution workflows by default, toggles system workflows, and filters by tag', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    await waitFor(() => {
      expect(screen.getByText('Overdue Outage Escalation')).toBeInTheDocument();
    });
    expect(screen.getByText('Billing Profile Read (Meter)')).toBeInTheDocument();
    expect(screen.getByText('SAP IS-U → Meter Assets')).toBeInTheDocument();
    // Separate Tag, Trigger, Latest Run, and Next Run columns with zero unnamed action column or taskQueue noise
    expect(screen.getByRole('columnheader', { name: 'Tag' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Trigger' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Latest Run' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Next Run' })).toBeInTheDocument();
    expect(screen.queryByRole('columnheader', { name: /Action/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('columnheader', { name: /Tags & Trigger/i })).not.toBeInTheDocument();
    expect(screen.queryByText('integrena-default')).not.toBeInTheDocument();
    expect(screen.getByText(/Page 1 of 1/i)).toBeInTheDocument();
    // System workflows are hidden by default until toggled
    expect(screen.queryByText('Connection Entity Sync')).not.toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /^Runs$/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /^Schedules$/i })).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Include System \(1\)/i }));
    expect(await screen.findByText('Connection Entity Sync')).toBeInTheDocument();

    const facetedFilterButton = (label: string) =>
      screen
        .getAllByRole('button', { name: label })
        .find((button) => button.getAttribute('aria-haspopup') === 'dialog');

    expect(facetedFilterButton('Tag')).toBeDefined();
    expect(facetedFilterButton('Trigger')).toBeDefined();

    await user.click(facetedFilterButton('Tag')!);
    await user.click(await screen.findByRole('option', { name: 'outage' }));
    await waitFor(() => {
      expect(screen.queryByText('Connection Entity Sync')).not.toBeInTheDocument();
      expect(screen.queryByText('Billing Profile Read (Meter)')).not.toBeInTheDocument();
    });
    expect(screen.getByText('Overdue Outage Escalation')).toBeInTheDocument();
  });

  it('navigates inside Workflows when clicking either a solution workflow or a connection sync', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(<WorkflowsPage onNavigate={onNavigate} />, {
      session: {
        capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
      },
    });

    const outageHeading = await screen.findByText('Overdue Outage Escalation');
    await user.click(outageHeading);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
    });

    await user.click(screen.getByText('SAP IS-U → Meter Assets'));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'platform.ConnectionEntitySyncWorkflow',
      connectionId: 'ig_con_local_sap_isu',
      entityId: 'ig_ent_local_meter_assets',
    });
  });

  it('computes viewport-fitted auto page sizes across screen heights without overflow', () => {
    const base = {
      containerTop: 220,
      headerHeight: 38,
      rowHeight: 58,
      footerHeight: 44,
      bottomMargin: 28,
      minRows: 6,
      maxRows: 50,
    };
    expect(computeViewportPageSize({ ...base, viewportHeight: 768 })).toBe(7);
    expect(computeViewportPageSize({ ...base, viewportHeight: 1080 })).toBe(12);
    expect(computeViewportPageSize({ ...base, viewportHeight: 1440 })).toBe(19);
    expect(computeViewportPageSize({ ...base, viewportHeight: 480 })).toBe(6);
  });

  it('surfaces ApiProblemBanner when backend returns 503', async () => {
    const repo = new FailingWorkflowsRepository();
    renderWithCockpit(<WorkflowsPage onNavigate={vi.fn()} />, {
      repository: repo,
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });

    await waitFor(() => {
      expect(screen.getByText(/Temporal Server unreachable/i)).toBeInTheDocument();
    });
  });
});

describe('WorkflowDetailPage', () => {
  it('renders timeline steps while hiding Force Terminate for non-admin operators', async () => {
    const user = userEvent.setup();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={vi.fn()} />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await user.click(await screen.findByRole('tab', { name: /Process.*step 2/i }));
    const techToggle = await screen.findByRole('button', { name: /Technical Details/i });
    await user.click(techToggle);
    expect(await screen.findByText(/Execution Timeline/i)).toBeInTheDocument();
    expect(screen.getByText('energy.execute_connection_entity_sync')).toBeInTheDocument();
    expect(screen.getByRole('tab', { name: /Synced Records \(1\)/i })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Cancel Run/i })).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Force Terminate/i })).not.toBeInTheDocument();
    expect(screen.getAllByText('ig_trc_wf_001').length).toBeGreaterThanOrEqual(1);
    expect(screen.getByRole('button', { name: /Open Workflow/i })).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /Replay from Stage/i })).toBeEnabled();
  });

  it('opens ReplaySheet from header Replay from Stage button and links to trace & workflow', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <WorkflowDetailPage workflowId="outage-esc:FDR-NORTH-12" onNavigate={onNavigate} />,
      {
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    await waitFor(() => {
      expect(screen.getAllByText('ig_trc_wf_001').length).toBeGreaterThanOrEqual(1);
    });

    await user.click(screen.getByRole('button', { name: /Open Workflow/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/definitions/$workflowType',
      workflowType: 'energy.OutageEscalationSweepWorkflow',
    });

    await user.click(screen.getByRole('button', { name: /Open Full Pipeline/i }));
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/lineage',
      q: 'ig_trc_wf_001',
    });

    await user.click(screen.getByRole('button', { name: /Replay from Stage/i }));
    expect(await screen.findByText(/Replay Pipeline Stage/i)).toBeInTheDocument();
    expect(screen.getByRole('combobox', { name: /Stage to Replay/i })).toBeInTheDocument();
  });

  it('renders invalid identifier alert when workflowId is whitespace', () => {
    renderWithCockpit(<WorkflowDetailPage workflowId="   " onNavigate={vi.fn()} />, {
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });
    expect(screen.getByText('Invalid Workflow Identifier')).toBeInTheDocument();
  });
});
