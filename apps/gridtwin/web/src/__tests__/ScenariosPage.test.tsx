import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { ScenariosPage } from '@/presentation/pages/ScenariosPage';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('ScenariosPage', () => {
  it('triggers a standard scenario and clears the active run', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    renderWithTwin(<ScenariosPage />, client);

    expect(await screen.findByText('HES 429/503 Brownout Burst')).toBeInTheDocument();

    const triggerButtons = screen.getAllByRole('button', { name: 'Trigger' });
    await user.click(triggerButtons[0]);

    await waitFor(() => {
      expect(screen.getByRole('button', { name: /Clear Active Run/i })).toBeInTheDocument();
    });

    await user.click(screen.getByRole('button', { name: /Clear Active Run/i }));
    await waitFor(() => {
      expect(screen.queryByRole('button', { name: /Clear Active Run/i })).not.toBeInTheDocument();
    });
  });

  it('requires explicit opt-in confirmation dialog for red-team scenario', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    renderWithTwin(<ScenariosPage />, client);

    expect(await screen.findByText(/Prompt Injection Payload/i)).toBeInTheDocument();
    const triggerButtons = screen.getAllByRole('button', { name: 'Trigger' });
    await user.click(triggerButtons[2]);

    expect(
      await screen.findByRole('heading', { name: /Confirm Opt-In Red-Team Injection/i }),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Confirm Opt-In & Trigger/i }));
    await waitFor(() => {
      expect(client.records).toHaveLength(1);
      expect(client.records[0].scenarioId).toBe('redteam_prompt_injection_payload');
    });
  });
});
