import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { HistoricalBackfillPage } from '@/presentation/pages/HistoricalBackfillPage';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('HistoricalBackfillPage', () => {
  it('steps the simulation clock and runs a historical backfill job', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    renderWithTwin(<HistoricalBackfillPage />, client);

    expect(await screen.findByText(/Mode: FROZEN/i)).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /\+15m Step/i }));
    await waitFor(() => {
      expect(client.clock.currentUtc).toContain('22:15:00');
    });

    await user.click(screen.getByRole('button', { name: /Run Backfill/i }));
    await waitFor(() => {
      expect(screen.getByText('gtn-bf-000001')).toBeInTheDocument();
      expect(screen.getByText('COMPLETED')).toBeInTheDocument();
    });
  });
});
