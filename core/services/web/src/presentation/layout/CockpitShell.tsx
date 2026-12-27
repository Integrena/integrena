import {
  AppShell,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  ThemeToggleButton,
} from '@integrena/ui';
import React, { useState } from 'react';
import { useNotificationUnreadCount, useOperatorSession } from '../../application';
import { canViewAuditLog } from '../../domain';
import {
  type CockpitNavigateFn,
  deriveOperatorRoleLabel,
  IntegrenaBrandLockup,
  OpsCommandPalette,
} from '../shared';
import { CockpitSessionFooter } from './CockpitSessionFooter';
import {
  buildCockpitNavGroups,
  type CockpitNavItem,
  toAppNavGroups,
} from './CockpitSidebar';
import { NotificationBellPopover } from './NotificationBellPopover';

export type { CockpitNavItem };

export interface CockpitShellProps {
  readonly activePath: string;
  readonly onNavigate: CockpitNavigateFn;
  readonly children: React.ReactNode;
}

export function CockpitShell({
  activePath,
  onNavigate,
  children,
}: CockpitShellProps): React.JSX.Element {
  const {
    cellId,
    orgUnitId,
    availableOrgUnits,
    setOrgUnitId,
    subject,
    email,
    authMode,
    capabilities,
    signOut,
  } = useOperatorSession();
  const [commandOpen, setCommandOpen] = useState(false);

  const canAudit = canViewAuditLog(capabilities);
  const operatorDisplayName = email && email.trim().length > 0 ? email.trim() : subject;
  const operatorInitial = operatorDisplayName.charAt(0).toUpperCase() || 'O';
  const operatorRoleLabel = deriveOperatorRoleLabel(capabilities);

  const unreadQuery = useNotificationUnreadCount();
  const unreadCount = unreadQuery.data ?? 0;
  const navGroups = toAppNavGroups(
    buildCockpitNavGroups({ unreadCount, canAudit }),
    activePath,
    onNavigate,
  );

  const sessionFooter = (
    <CockpitSessionFooter
      cellId={cellId}
      operatorDisplayName={operatorDisplayName}
      operatorInitial={operatorInitial}
      operatorRoleLabel={operatorRoleLabel}
      showSignOut={authMode === 'oidc'}
      onSignOut={signOut}
    />
  );

  const headerRight = (
    <>
      <NotificationBellPopover unreadCount={unreadCount} onNavigate={onNavigate} />

      {availableOrgUnits.length > 1 ? (
        <Select value={orgUnitId} onValueChange={setOrgUnitId}>
          <SelectTrigger aria-label="Operating unit scope" className="h-8 w-40 font-mono text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            {availableOrgUnits.map((ou) => (
              <SelectItem key={ou} value={ou} className="font-mono text-xs">
                {ou}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
      ) : (
        <span className="inline-flex rounded-md border border-border bg-muted px-2 py-1 font-mono text-xs text-muted-foreground">
          OU: {orgUnitId}
        </span>
      )}

      <ThemeToggleButton />
    </>
  );

  return (
    <AppShell
      brand={<IntegrenaBrandLockup />}
      navGroups={navGroups}
      navAriaLabel="Operations Navigation"
      mobileNavAriaLabel="Mobile Operations Navigation"
      mobileNavDescription="Mobile navigation for Integrena"
      sidebarFooter={sessionFooter}
      headerRight={headerRight}
      overlay={
        <OpsCommandPalette
          open={commandOpen}
          onOpenChange={setCommandOpen}
          onNavigate={onNavigate}
        />
      }
    >
      {children}
    </AppShell>
  );
}
