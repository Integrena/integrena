import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  PlatformCapability,
  type WorkflowCatalogItem,
  WorkflowExecutionStatus,
  WorkflowLinkKind,
  type WorkflowLinkNode,
  WorkflowLinkStatus,
  WorkflowTriggerKind,
} from '../domain';
import { LineageWorkflowLinksSection } from '../presentation/pages/lineage/LineageWorkflowLinksSection';
import { buildWorkflowCatalogTree } from '../presentation/pages/workflows/workflow-catalog-tree';
import { WorkflowCatalogTree } from '../presentation/pages/workflows/WorkflowCatalogTree';
import { WorkflowLinksTreePanel } from '../presentation/pages/workflows/WorkflowLinksTreePanel';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

const SAMPLE_CATALOG: readonly WorkflowCatalogItem[] = [
  {
    workflowType: 'orders.ResponseWorkflow',
    displayName: 'Live Partner Orders · Receive Partner Response',
    tags: ['orders'],
    triggerKinds: [WorkflowTriggerKind.WEBHOOK],
    taskQueue: 'default',
    description: 'Handles async partner responses.',
    entityKeys: [],
    entityFilters: {},
    bulkView: null,
    isSystem: false,
    connectionId: null,
    connectionEntityId: null,
    workflowIdPrefix: null,
    scheduleId: null,
    activeScheduleCount: 0,
    nextScheduledRunUtc: null,
    latestRunId: null,
    latestRunStatus: null,
    latestRunStartedAtUtc: null,
    flowGroupKey: 'orders-live',
    flowGroupLabel: 'Live Partner Orders',
    parentWorkflowType: 'orders.DispatchWorkflow',
    stepOrder: 2,
    waitingLinksCount: 0,
  },
  {
    workflowType: 'orders.DispatchWorkflow',
    displayName: 'Live Partner Orders · Send Order to Partner',
    tags: ['orders'],
    triggerKinds: [WorkflowTriggerKind.WEBHOOK],
    taskQueue: 'default',
    description: 'Dispatches partner requests and waits for async responses.',
    entityKeys: [],
    entityFilters: {},
    bulkView: null,
    isSystem: false,
    connectionId: null,
    connectionEntityId: null,
    workflowIdPrefix: null,
    scheduleId: null,
    activeScheduleCount: 0,
    nextScheduledRunUtc: null,
    latestRunId: 'wf-dispatch-1',
    latestRunStatus: WorkflowExecutionStatus.COMPLETED,
    latestRunStartedAtUtc: '2026-12-20T10:00:00Z',
    flowGroupKey: 'orders-live',
    flowGroupLabel: 'Live Partner Orders',
    parentWorkflowType: null,
    stepOrder: 1,
    waitingLinksCount: 3,
  },
  {
    workflowType: 'orders.DailyReportWorkflow',
    displayName: 'Daily Order Summary',
    tags: ['reports'],
    triggerKinds: [WorkflowTriggerKind.SCHEDULED],
    taskQueue: 'default',
    description: 'Standalone scheduled daily report.',
    entityKeys: [],
    entityFilters: {},
    bulkView: null,
    isSystem: false,
    connectionId: null,
    connectionEntityId: null,
    workflowIdPrefix: null,
    scheduleId: null,
    activeScheduleCount: 1,
    nextScheduledRunUtc: '2099-01-02T10:30:00Z',
    latestRunId: null,
    latestRunStatus: null,
    latestRunStartedAtUtc: null,
  },
];

function makeLink(index: number, overrides: Partial<WorkflowLinkNode> = {}): WorkflowLinkNode {
  return {
    id: `ig_wfl_${index}`,
    moduleName: 'orders',
    rootWorkflowId: 'wf-parent-1',
    parentWorkflowId: 'wf-parent-1',
    parentWorkflowType: 'orders.DispatchWorkflow',
    parentDisplayName: 'Live Partner Orders · Send Order to Partner',
    childWorkflowId: `wf-child-${index}`,
    childWorkflowType: 'orders.ResponseWorkflow',
    childDisplayName: 'Live Partner Orders · Receive Partner Response',
    linkKind: WorkflowLinkKind.ASYNC_RESPONSE,
    status: WorkflowLinkStatus.COMPLETED,
    correlationKey: `partner:job-${index}`,
    secondaryKey: null,
    itemLabel: `Order #${index}`,
    waitingOnLabel: 'Partner Webhook',
    rootTraceId: 'ig_trc_parent_1',
    childTraceId: `ig_trc_child_${index}`,
    connectionId: 'conn-1',
    vendor: 'partner-a',
    expiresAtUtc: '2026-12-20T12:15:00Z',
    linkedAtUtc: '2026-12-20T12:01:00Z',
    completedAtUtc: '2026-12-20T12:02:00Z',
    createdAtUtc: '2026-12-20T12:00:00Z',
    updatedAtUtc: '2026-12-20T12:02:00Z',
    ...overrides,
  };
}

describe('WorkflowCatalogTree', () => {
  it('groups connected workflows under a collapsible directory ordered by stepOrder', async () => {
    const user = userEvent.setup();
    const onSelect = vi.fn();
    const nodes = buildWorkflowCatalogTree(SAMPLE_CATALOG);
    expect(nodes).toHaveLength(2);
    expect(nodes[0]?.kind).toBe('directory');
    if (nodes[0]?.kind === 'directory') {
      expect(nodes[0].children.map((c) => c.stepOrder)).toEqual([1, 2]);
      expect(nodes[0].totalWaitingCount).toBe(3);
    }

    renderWithCockpit(
      <WorkflowCatalogTree nodes={nodes} forceExpandAll={false} onSelectWorkflow={onSelect} />,
    );

    expect(screen.getByText('Live Partner Orders')).toBeInTheDocument();
    expect(screen.getByText('2 connected')).toBeInTheDocument();
    expect(screen.getByText('3 waiting')).toBeInTheDocument();
    expect(screen.getByText('Daily Order Summary')).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Latest Run' })).toBeInTheDocument();
    expect(screen.getByRole('columnheader', { name: 'Next Run' })).toBeInTheDocument();
    expect(screen.queryByText('Expand')).not.toBeInTheDocument();
    expect(screen.queryByText('Open')).not.toBeInTheDocument();
    expect(screen.getByText(/\d{2}-[A-Z][a-z]{2}-2099, \d{2}:\d{2}:\d{2}/)).toBeInTheDocument();
    expect(screen.getByText(/^in \d+d/)).toBeInTheDocument();
    // Collapsed by default: child steps stay hidden until expanded.
    expect(screen.queryByText('Send Order to Partner')).not.toBeInTheDocument();
    expect(screen.queryByText('Receive Partner Response')).not.toBeInTheDocument();

    // Expanding reveals child steps in stepOrder; collapsing hides them again.
    await user.click(screen.getByRole('button', { name: /Live Partner Orders/i }));
    expect(screen.getByText('Send Order to Partner')).toBeInTheDocument();
    expect(screen.getByText('Receive Partner Response')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Live Partner Orders/i }));
    expect(screen.queryByText('Send Order to Partner')).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Live Partner Orders/i }));
    await user.click(screen.getByText('Receive Partner Response'));
    expect(onSelect).toHaveBeenCalledWith(SAMPLE_CATALOG[0]);
  });
});

describe('WorkflowLinksTreePanel', () => {
  it('hides completely for standalone runs without parent or child links', async () => {
    const repo = new InMemoryOpsCockpitRepository();
    renderWithCockpit(
      <WorkflowLinksTreePanel workflowId="standalone-wf-1" onNavigate={vi.fn()} />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );
    await waitFor(() => {
      expect(screen.queryByLabelText('Linked workflow runs')).not.toBeInTheDocument();
    });
  });

  it('supports status filters, cursor pagination, and navigation to linked child and parent runs', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    const repo = new InMemoryOpsCockpitRepository();
    const links: WorkflowLinkNode[] = [
      makeLink(0, {
        childWorkflowId: null,
        status: WorkflowLinkStatus.WAITING,
        itemLabel: 'Order #WAIT',
        waitingOnLabel: 'Partner Webhook',
      }),
      ...Array.from({ length: 21 }, (_, idx) => makeLink(idx + 1)),
    ];
    repo.setWorkflowLinks(links);

    renderWithCockpit(
      <WorkflowLinksTreePanel workflowId="wf-parent-1" onNavigate={onNavigate} />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    expect(await screen.findByText('Order #WAIT')).toBeInTheDocument();
    expect(screen.getByText('Waiting on Partner Webhook')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Load 20 more' })).toBeInTheDocument();

    // Load 2nd cursor page and confirm Order #21 appears.
    await user.click(screen.getByRole('button', { name: 'Load 20 more' }));
    expect(await screen.findByText('Order #21')).toBeInTheDocument();

    // Filter to Waiting status via the shared Status faceted filter dropdown.
    const statusFilterBtn = screen
      .getAllByRole('button', { name: /^Status/i })
      .find((btn) => btn.getAttribute('aria-haspopup') === 'dialog');
    expect(statusFilterBtn).toBeDefined();
    await user.click(statusFilterBtn!);
    await user.click(await screen.findByRole('option', { name: /Waiting/i }));
    await waitFor(() => {
      expect(screen.queryByText('Order #1')).not.toBeInTheDocument();
    });
    expect(screen.getByText('Order #WAIT')).toBeInTheDocument();

    // Reset filter and click a completed child run row.
    await user.click(screen.getByRole('button', { name: /Clear|Reset/i }));
    const childCell = await screen.findByText('Order #1');
    await user.click(childCell);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/$workflowId',
      workflowId: 'wf-child-1',
    });
  });

  it('renders clickable Parent node when viewing a child run', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    const repo = new InMemoryOpsCockpitRepository();
    repo.setWorkflowLinks([makeLink(5)]);

    renderWithCockpit(
      <WorkflowLinksTreePanel workflowId="wf-child-5" onNavigate={onNavigate} />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );

    const parentCell = await screen.findByText('Send Order to Partner');
    expect(screen.queryByText('orders.DispatchWorkflow')).not.toBeInTheDocument();
    await user.click(parentCell);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/$workflowId',
      workflowId: 'wf-parent-1',
    });
  });

  it('renders LineageWorkflowLinksSection without orphan treeitem roles', () => {
    renderWithCockpit(<LineageWorkflowLinksSection links={[makeLink(9)]} onNavigate={vi.fn()} />);
    expect(screen.getByText('Connected Workflow Runs (1)')).toBeInTheDocument();
    expect(screen.queryByRole('treeitem')).not.toBeInTheDocument();
  });
});
