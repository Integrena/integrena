import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { UtilitySystemsPage } from '@/presentation/pages/UtilitySystemsPage';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('UtilitySystemsPage', () => {
  it('renders mounted utility systems and executes a manual tick', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    renderWithTwin(<UtilitySystemsPage />, client);

    expect(await screen.findByText('hes_zonos')).toBeInTheDocument();
    expect(screen.getByText('cis_sap_isu')).toBeInTheDocument();
    expect(screen.getByText('120 / 120')).toBeInTheDocument();

    const tickButtons = screen.getAllByRole('button', { name: /Tick/i });
    await user.click(tickButtons[0]);

    await waitFor(() => {
      expect(screen.getByText('121 / 120')).toBeInTheDocument();
    });
  });
});
