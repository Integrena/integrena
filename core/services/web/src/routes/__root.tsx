import { Toaster, useAppTheme } from '@integrena/ui';
import { createRootRoute, Outlet } from '@tanstack/react-router';
import React from 'react';

function RootLayout(): React.JSX.Element {
  const { resolvedTheme } = useAppTheme();

  return (
    <>
      <Outlet />
      <Toaster richColors position="bottom-right" theme={resolvedTheme} />
    </>
  );
}

export const Route = createRootRoute({
  component: RootLayout,
});
