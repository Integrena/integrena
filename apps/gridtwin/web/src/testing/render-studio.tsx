/** Shared test renderer wrapping GridTwin views with QueryClientProvider and TwinClientProvider. */

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render } from '@testing-library/react';
import type React from 'react';
import { TwinClientProvider } from '@/application/twin-context';
import type { TwinClientPort } from '@/ports/twin-client';

export function renderWithTwin(ui: React.ReactElement, client: TwinClientPort) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
    },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <TwinClientProvider client={client}>{ui}</TwinClientProvider>
    </QueryClientProvider>,
  );
}
