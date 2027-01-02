import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { PlatformCapability } from '../domain';
import { CockpitShell } from '../presentation/layout/CockpitShell';
import { NotificationDetailPage, NotificationsPage } from '../presentation/pages';
import { renderWithCockpit } from '../testing';

describe('CockpitShell Notifications Badge', () => {
  it('renders grouped sidebar navigation with unread bell badge', async () => {
    const onNavigate = vi.fn();
    renderWithCockpit(
      <CockpitShell activePath="/batches" onNavigate={onNavigate}>
        <div>Batches Body</div>
      </CockpitShell>,
      {
        session: {
          capabilities: new Set([
            PlatformCapability.OPS_VIEWER,
            PlatformCapability.OPS_OPERATOR,
            PlatformCapability.OPS_REPLAY_ADMIN,
            PlatformCapability.SECURITY_AUDITOR,
          ]),
        },
      },
    );

    expect(screen.getByText('Dashboard')).toBeInTheDocument();
    expect(screen.getByText('Notifications')).toBeInTheDocument();
    expect(screen.getByText('Connections')).toBeInTheDocument();
    expect(screen.getByText('Workflows')).toBeInTheDocument();
    expect(screen.getByText('Data')).toBeInTheDocument();
    expect(screen.getByText('Quarantine')).toBeInTheDocument();
    expect(screen.getByText('Policies')).toBeInTheDocument();
    expect(screen.getByText('Calendar')).toBeInTheDocument();
    expect(screen.getByText('Audit Log')).toBeInTheDocument();
    expect(screen.queryByText('Deliveries')).not.toBeInTheDocument();
    expect(screen.queryByText('Outages')).not.toBeInTheDocument();
    expect(
      screen.queryByRole('navigation', { name: 'Data workspace sections' }),
    ).not.toBeInTheDocument();

    await waitFor(() => {
      expect(
        screen.getByRole('button', { name: /Notifications \(1 unread\)/i }),
      ).toBeInTheDocument();
    });
  });
});

describe('NotificationsPage', () => {
  it('navigates to full-page notification detail on inbox row click', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(<NotificationsPage onNavigate={onNavigate} />, {
      session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
    });

    const alertTitle = await screen.findByText('Feeder FDR-NORTH-12 Outage Escalated to OMS');
    expect(screen.getByText('+42')).toBeInTheDocument();
    expect(screen.getByText('energy.outage.escalated')).toBeInTheDocument();

    await user.click(alertTitle);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/notifications/$notificationId',
      notificationId: 'ntf_local_outage_001',
    });
  });

  it('renders NotificationDetailPage with context, channel deliveries, and resolution link', async () => {
    const user = userEvent.setup();
    const onNavigate = vi.fn();
    renderWithCockpit(
      <NotificationDetailPage notificationId="ntf_local_outage_001" onNavigate={onNavigate} />,
      {
        session: {
          capabilities: new Set([
            PlatformCapability.OPS_VIEWER,
            PlatformCapability.OPS_OPERATOR,
          ]),
        },
      },
    );

    expect(
      await screen.findByText('Feeder FDR-NORTH-12 Outage Escalated to OMS'),
    ).toBeInTheDocument();
    expect(screen.getByText('Event Context')).toBeInTheDocument();
    expect(screen.getByText('ig_trc_outage_local_001')).toBeInTheDocument();
    expect(screen.getByText('energy.outage.escalated')).toBeInTheDocument();
    expect(await screen.findByText('PagerDuty On-Call Dispatch')).toBeInTheDocument();

    const openButtons = screen.getAllByRole('button', { name: /Open Trace/i });
    await user.click(openButtons[0]!);
    expect(onNavigate).toHaveBeenCalledWith({
      to: '/workflows/$workflowId',
      workflowId: 'outage-esc:FDR-NORTH-12',
    });
  });

  it('opens Delete Alert Rule confirmation modal', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<NotificationsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_OPERATOR,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Alert Rules/i }));
    await waitFor(() => {
      expect(screen.getByText('Outage Escalations (In-App)')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Delete rule Outage Escalations/i }));
    expect(screen.getByText('Delete Alert Rule')).toBeInTheDocument();
  });

  it('opens Add Alert Rule dialog with accessible channel selector', async () => {
    const user = userEvent.setup();
    renderWithCockpit(<NotificationsPage onNavigate={vi.fn()} />, {
      session: {
        capabilities: new Set([
          PlatformCapability.OPS_VIEWER,
          PlatformCapability.OPS_REPLAY_ADMIN,
        ]),
      },
    });

    await user.click(screen.getByRole('tab', { name: /Alert Rules/i }));
    await user.click(screen.getByRole('button', { name: /Add Alert Rule/i }));

    expect(screen.getByLabelText('Rule Name')).toBeInTheDocument();
    expect(screen.getByLabelText('Alert rule channel')).toBeInTheDocument();
    expect(screen.getByLabelText('Alert rule minimum severity')).toBeInTheDocument();
  });
});
