import { screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { GridTwinApp } from '@/presentation/GridTwinApp';
import { InMemoryTwinClient } from '@/testing/fake-twin-client';
import { renderWithTwin } from '@/testing/render-studio';

describe('GridTwinApp', () => {
  it('navigates across all 5 functional views and resets the virtual utility', async () => {
    const user = userEvent.setup();
    const client = new InMemoryTwinClient();
    await client.triggerScenario({ scenarioId: 'hes_brownout_429_503', utilityId: 'default' });

    renderWithTwin(<GridTwinApp initialView="overview" />, client);

    expect(await screen.findByRole('heading', { name: 'Grid Overview' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Utility Systems' }));
    expect(await screen.findByRole('heading', { name: 'Utility Systems' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Scenarios' }));
    expect(await screen.findByRole('heading', { name: 'Scenario Launcher' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Historical Backfill' }));
    expect(await screen.findByRole('heading', { name: 'Historical Backfill' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: 'Verification' }));
    expect(await screen.findByRole('heading', { name: 'Verification' })).toBeInTheDocument();
    expect(await screen.findByText('ig_gtn_000001')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /Reset Virtual Utility/i }));
    await user.click(screen.getByRole('button', { name: 'Reset World' }));
    await waitFor(() => {
      expect(client.records).toHaveLength(0);
    });
  });
});
