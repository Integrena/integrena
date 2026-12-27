import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { TwinApiError } from '@/ports/twin-client';
import { GridOverviewPage } from '@/presentation/pages/GridOverviewPage';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('GridOverviewPage', () => {
  it('renders utility KPIs and trips/restores a transformer', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    renderWithTwin(<GridOverviewPage />, client);

    expect(await screen.findByText('1.425 MW')).toBeInTheDocument();
    expect(screen.getByText('TX-NORTH-01')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Trip' }));
    await waitFor(() => {
      expect(screen.getByText('TRIPPED')).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: 'Restore' }));
    await waitFor(() => {
      expect(screen.getByText('HEALTHY')).toBeInTheDocument();
    });
  });

  it('displays remediation hint banner when Control Plane is unreachable', async () => {
    const client = new InMemoryTwinClient();
    client.failNextWith = new TwinApiError({
      statusCode: 0,
      code: 'GRIDTWIN_UNREACHABLE',
      message: 'Connection refused.',
      remediationHint: 'Start GridTwin backend via pnpm dev.',
    });
    renderWithTwin(<GridOverviewPage />, client);

    expect(await screen.findByRole('alert')).toHaveTextContent('GRIDTWIN_UNREACHABLE');
    expect(screen.getByText(/Start GridTwin backend via pnpm dev/i)).toBeInTheDocument();
  });
});
