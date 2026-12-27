import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { VerificationPage } from '@/presentation/pages/VerificationPage';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('VerificationPage', () => {
  it('renders trace reconciliation metrics and clears an active verification record', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    await client.triggerScenario({
      scenarioId: 'hes_brownout_429_503',
      utilityId: 'default',
    });

    renderWithTwin(<VerificationPage />, client);

    expect(await screen.findByText('ig_gtn_000001')).toBeInTheDocument();
    expect(screen.getAllByText('100.0%')).toHaveLength(2);
    expect(screen.getByText('42.5 ms')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Clear' }));
    await waitFor(() => {
      expect(screen.getByText('CLEARED')).toBeInTheDocument();
    });
  });

  it('shows empty state when no verification records exist', async () => {
    const client = new InMemoryTwinClient();
    renderWithTwin(<VerificationPage />, client);

    expect(await screen.findByText(/No verification records match this filter/i)).toBeInTheDocument();
  });
});
