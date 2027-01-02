import '@testing-library/jest-dom/vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { Activity, ServerCog } from 'lucide-react';
import { describe, expect, it, vi } from 'vitest';
import { AppShell } from '../components/ui/app-shell';
import { PageEmptyState, PageErrorBanner, PageLoadingSkeleton } from '../components/ui/page-state';

describe('AppShell', () => {
  it('renders brand, grouped sidebar nav with active landmark, and mobile drawer', async () => {
    const onSelectOverview = vi.fn();
    const onSelectSystems = vi.fn();
    render(
      <AppShell
        brand={<span>Integrena Test App</span>}
        navAriaLabel="Test Primary Navigation"
        mobileNavAriaLabel="Test Mobile Navigation"
        navGroups={[
          {
            heading: 'Overview',
            items: [
              {
                id: 'overview',
                label: 'Overview',
                icon: <Activity aria-hidden="true" className="h-4 w-4" />,
                active: true,
                onSelect: onSelectOverview,
              },
              {
                id: 'systems',
                label: 'Systems',
                icon: <ServerCog aria-hidden="true" className="h-4 w-4" />,
                active: false,
                badgeCount: 3,
                onSelect: onSelectSystems,
              },
            ],
          },
        ]}
        headerLeft={<span>Header Left</span>}
        headerRight={<span>Header Right</span>}
        sidebarFooter={<div>Footer Area</div>}
      >
        <div>Main Body</div>
      </AppShell>,
    );

    expect(screen.getByText('Integrena Test App')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Overview' })).toHaveAttribute('aria-current', 'page');
    expect(screen.getByText('Header Left')).toBeInTheDocument();
    expect(screen.getByText('Header Right')).toBeInTheDocument();
    expect(screen.getByText('Footer Area')).toBeInTheDocument();
    expect(screen.getByText('Main Body')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: /Systems/ }));
    expect(onSelectSystems).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole('button', { name: 'Open navigation menu' }));
    expect(
      await screen.findByRole('navigation', { name: 'Test Mobile Navigation' }),
    ).toBeInTheDocument();
  });

  it('renders PageLoadingSkeleton, PageEmptyState, and PageErrorBanner with retry', async () => {
    const onRetry = vi.fn();
    render(
      <div>
        <PageLoadingSkeleton label="Loading metrics" />
        <PageEmptyState title="No items" description="Nothing found." />
        <PageErrorBanner
          title="Load Failed"
          message="Service unavailable"
          remediationHint="Check backend status."
          onRetry={onRetry}
        />
      </div>,
    );

    expect(screen.getByLabelText('Loading metrics')).toHaveAttribute('aria-busy', 'true');
    expect(screen.getByText('No items')).toBeInTheDocument();
    expect(screen.getByText('Check backend status.')).toBeInTheDocument();

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    expect(onRetry).toHaveBeenCalledTimes(1);
  });
});
