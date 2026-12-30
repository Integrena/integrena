import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  ConnectionAuthType,
  ConnectionProtocol,
  PlatformCapability,
  PlatformConnectionCategory,
} from '../domain';
import { ConnectionDetailPage } from '../presentation/pages';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Capability-Driven Connection Onboarding UI', () => {
  it('renders Connector Catalog onboarding badge on Oracle MDM without live probe confusion', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="entities"
        onNavigate={vi.fn()}
      />,
      { repository: repo },
    );

    expect(await screen.findByText('Connector Catalog')).toBeInTheDocument();
    const browseButtons = screen.getAllByRole('button', { name: /Browse Catalog Entities/i });
    await user.click(browseButtons[0]!);

    expect(await screen.findByText('Discover & Add Entities')).toBeInTheDocument();
    await waitFor(() => {
      expect(screen.getAllByText('Connector Catalog').length).toBeGreaterThanOrEqual(2);
    });
  });

  it('renders native Topics tab on Kafka connections and peeks scrubbed samples', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();
    const created = await repo.createConnection({
      slug: 'redpanda-live',
      name: 'Redpanda Live Bus',
      category: PlatformConnectionCategory.MESSAGING,
      vendor: 'kafka',
      protocol: ConnectionProtocol.KAFKA,
      endpointUrl: 'localhost:19092',
      authType: ConnectionAuthType.NONE,
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId={created.value.id}
        initialTab="topics"
        onNavigate={vi.fn()}
      />,
      { repository: repo },
    );

    expect(await screen.findByRole('tab', { name: /Topics/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Entities/i })).not.toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Browse Topics/i }));
    expect(await screen.findByText('energy.outages.realtime')).toBeInTheDocument();

    const peekButtons = screen.getAllByRole('button', { name: /Peek 5 Samples/i });
    await user.click(peekButtons[0]!);
    expect(await screen.findByText(/POWER_OUTAGE/)).toBeInTheDocument();
  });

  it('renders native Paths tab on SFTP connections and previews glob matches', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();
    const created = await repo.createConnection({
      slug: 'sftp-ami-drops',
      name: 'SFTP AMI Drops',
      category: PlatformConnectionCategory.GATEWAY,
      vendor: 'sftp',
      protocol: ConnectionProtocol.SFTP,
      endpointUrl: 'sftp://files.utility.internal:22/drops',
      authType: ConnectionAuthType.NONE,
    });
    expect(created.ok).toBe(true);
    if (!created.ok) return;

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId={created.value.id}
        initialTab="paths"
        onNavigate={vi.fn()}
      />,
      { repository: repo },
    );

    expect(await screen.findByRole('tab', { name: /Paths/i })).toBeInTheDocument();
    expect(screen.queryByRole('tab', { name: /Entities/i })).not.toBeInTheDocument();

    await user.type(screen.getByLabelText('Directory Prefix'), 'inbound/ami');
    await user.click(screen.getByRole('button', { name: /Preview Matching Files/i }));

    expect(await screen.findByText('ami_intervals_01.xml')).toBeInTheDocument();
    expect(screen.getByText('2 matched of 3')).toBeInTheDocument();
  });

  it('loads recent scrubbed webhook samples on demand for operators and hides for viewers', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    const { unmount } = renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="webhooks"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: {
          capabilities: new Set([PlatformCapability.OPS_VIEWER, PlatformCapability.OPS_OPERATOR]),
        },
      },
    );

    expect(await screen.findByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /Inspect Recent Samples/i }));
    expect(await screen.findByText('unmapped.test.event')).toBeInTheDocument();
    expect(screen.getByText('Unrouted')).toBeInTheDocument();
    unmount();

    renderWithCockpit(
      <ConnectionDetailPage
        connectionId="conn_oracle_mdm"
        initialTab="webhooks"
        onNavigate={vi.fn()}
      />,
      {
        repository: repo,
        session: { capabilities: new Set([PlatformCapability.OPS_VIEWER]) },
      },
    );
    expect(await screen.findByText('Oracle MDM Inbound Gateway')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Inspect Recent Samples/i })).not.toBeInTheDocument();
  });
});
