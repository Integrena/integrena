import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import {
  ConnectionProtocol,
  getProtocolEndpointMeta,
  PlatformCapability,
  WebhookVerificationStrategy,
} from '../domain';
import { CreateWebhookEndpointSheet } from '../presentation/components/connections/CreateWebhookEndpointSheet';
import { ConnectionDetailPage } from '../presentation/pages';
import { parseCockpitDeepLink } from '../presentation/shared';
import { InMemoryOpsCockpitRepository, renderWithCockpit } from '../testing';

describe('Connection Detail Webhooks Tab', () => {
  it('rotates webhook secret for bound endpoint', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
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

    expect(
      await screen.findByText('Oracle MDM Inbound Gateway', {}, { timeout: 5000 }),
    ).toBeInTheDocument();

    expect(screen.getByText(/\/api\/v1\/ingress\/oracle-mdm/)).toBeInTheDocument();
    expect(screen.getByText('mdm.remote_disconnect.requested')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Rotate Secret/i }));
    await user.type(screen.getByLabelText('New Primary Secret Ref'), 'secret/oracle-mdm-hmac-v2');
    await user.click(screen.getByRole('button', { name: /^Rotate Secret$/i }));

    await waitFor(() => {
      expect(screen.getByText('secret/oracle-mdm-hmac-v2')).toBeInTheDocument();
    });
  });

  it('adds a COMMAND event route with aligned dispatch mode', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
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

    expect(
      await screen.findByText('Oracle MDM Inbound Gateway', {}, { timeout: 5000 }),
    ).toBeInTheDocument();
    expect(screen.getByRole('button', { name: /New Webhook/i })).toBeInTheDocument();
    expect(screen.getByText('Multiplexed')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Add Route/i }));
    const patternInput = screen.getByLabelText('Event Pattern');
    await user.clear(patternInput);
    await user.type(patternInput, 'hes.command.completed');
    await user.click(screen.getByRole('button', { name: /^Add Route$/i }));

    await waitFor(() => {
      expect(screen.getByText('hes.command.completed')).toBeInTheDocument();
    });
  });

  it('parses webhooks tab deep links safely', () => {
    expect(parseCockpitDeepLink('/connections/conn_oracle_mdm?tab=webhooks')).toEqual({
      to: '/connections/$connectionId',
      connectionId: 'conn_oracle_mdm',
      tab: 'webhooks',
    });
  });

  it('exposes webhook capability only on HTTP/SOAP/WEBHOOK protocols', () => {
    expect(getProtocolEndpointMeta(ConnectionProtocol.REST).supportsWebhooks).toBe(true);
    expect(getProtocolEndpointMeta(ConnectionProtocol.SOAP).supportsWebhooks).toBe(true);
    expect(getProtocolEndpointMeta(ConnectionProtocol.WEBHOOK).supportsWebhooks).toBe(true);
    expect(getProtocolEndpointMeta(ConnectionProtocol.KAFKA).supportsWebhooks).toBe(false);
    expect(getProtocolEndpointMeta(ConnectionProtocol.SFTP).supportsWebhooks).toBe(false);
  });

  it('shows Active status badge to OPS_VIEWER without mutation controls', async () => {
    const repo = new InMemoryOpsCockpitRepository();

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

    expect(
      await screen.findByText('Oracle MDM Inbound Gateway', {}, { timeout: 5000 }),
    ).toBeInTheDocument();

    expect(screen.getByText('Active')).toBeInTheDocument();
    expect(screen.queryByRole('switch')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /New Webhook/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Rotate Secret/i })).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /Add Route/i })).not.toBeInTheDocument();
  });

  it('toggles webhook endpoint active state to Paused', async () => {
    const user = userEvent.setup();
    const repo = new InMemoryOpsCockpitRepository();

    renderWithCockpit(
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

    expect(
      await screen.findByText('Oracle MDM Inbound Gateway', {}, { timeout: 5000 }),
    ).toBeInTheDocument();

    await user.click(
      screen.getByRole('switch', { name: /Toggle Oracle MDM Inbound Gateway active/i }),
    );

    await waitFor(() => {
      expect(screen.getByText('Paused')).toBeInTheDocument();
    });
  });

  it('submits MUTUAL_TLS webhook endpoint creation with client subject DN', async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn().mockResolvedValue(true);
    const onOpenChange = vi.fn();

    renderWithCockpit(
      <CreateWebhookEndpointSheet
        open
        onOpenChange={onOpenChange}
        connectionId="conn_oracle_mdm"
        defaultSlug="oracle-mdm-mtls"
        defaultName="Oracle MDM mTLS"
        isPending={false}
        onSubmit={onSubmit}
      />,
    );

    const strategyTrigger = screen.getByRole('combobox', { name: /Verification Strategy/i });
    strategyTrigger.focus();
    await user.keyboard('{Enter}');
    await user.click(await screen.findByRole('option', { name: /Mutual TLS/i }));
    await user.type(screen.getByLabelText('Allowed mTLS Client Subject'), 'CN=mdm.utility.internal');
    await user.click(screen.getByRole('button', { name: /Create Webhook/i }));

    await waitFor(() => {
      expect(onSubmit).toHaveBeenCalledWith({
        endpointSlug: 'oracle-mdm-mtls',
        name: 'Oracle MDM mTLS',
        verificationStrategy: WebhookVerificationStrategy.MUTUAL_TLS,
        primarySecretRef: null,
        allowedMtlsSubject: 'CN=mdm.utility.internal',
        boundConnectionId: 'conn_oracle_mdm',
      });
    });
  });
});
