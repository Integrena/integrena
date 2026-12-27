/** Dependency-injected TwinClient context holding active utility namespace & optional admin token. */

import * as React from 'react';
import { HttpTwinClient } from '@/adapters/http/http-twin-client';
import type { TwinClientPort } from '@/ports/twin-client';

export interface TwinContextValue {
  readonly client: TwinClientPort;
  readonly utilityId: string;
  readonly setUtilityId: (utilityId: string) => void;
  readonly adminToken: string;
  readonly setAdminToken: (token: string) => void;
}

const TwinContext = React.createContext<TwinContextValue | null>(null);

export interface TwinClientProviderProps {
  readonly client?: TwinClientPort;
  readonly initialUtilityId?: string;
  readonly children: React.ReactNode;
}

export function TwinClientProvider({
  client,
  initialUtilityId = 'default',
  children,
}: TwinClientProviderProps) {
  const [utilityId, setUtilityId] = React.useState(initialUtilityId);
  const [adminToken, setAdminTokenState] = React.useState('');
  const tokenRef = React.useRef('');

  const setAdminToken = React.useCallback((next: string) => {
    tokenRef.current = next;
    setAdminTokenState(next);
  }, []);

  const resolvedClient = React.useMemo<TwinClientPort>(
    () => client ?? new HttpTwinClient({ getAdminToken: () => tokenRef.current }),
    [client],
  );

  const value = React.useMemo<TwinContextValue>(
    () => ({
      client: resolvedClient,
      utilityId,
      setUtilityId,
      adminToken,
      setAdminToken,
    }),
    [resolvedClient, utilityId, adminToken, setAdminToken],
  );

  return <TwinContext.Provider value={value}>{children}</TwinContext.Provider>;
}

export function useTwinContext(): TwinContextValue {
  const ctx = React.useContext(TwinContext);
  if (!ctx) {
    throw new Error('useTwinContext must be used inside TwinClientProvider');
  }
  return ctx;
}
