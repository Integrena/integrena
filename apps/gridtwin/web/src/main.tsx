import '@fontsource-variable/inter';
import { AppThemeProvider } from '@integrena/ui';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import React from 'react';
import ReactDOM from 'react-dom/client';
import { TwinClientProvider } from '@/application/twin-context';
import '@/index.css';
import { GridTwinApp } from '@/presentation/GridTwinApp';

const queryClient = new QueryClient({
  defaultOptions: {
    queries: {
      retry: false,
      refetchOnWindowFocus: false,
    },
  },
});

const rootElement = document.getElementById('root');
if (!rootElement) {
  throw new Error('Root element #root not found in document');
}

ReactDOM.createRoot(rootElement).render(
  <React.StrictMode>
    <AppThemeProvider>
      <QueryClientProvider client={queryClient}>
        <TwinClientProvider>
          <GridTwinApp />
        </TwinClientProvider>
      </QueryClientProvider>
    </AppThemeProvider>
  </React.StrictMode>,
);
