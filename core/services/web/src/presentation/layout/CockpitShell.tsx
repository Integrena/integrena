import {
  Button,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import { Menu, Moon, Sun } from 'lucide-react';
import React, { useState } from 'react';
import {
  useAppTheme,
  useNotificationUnreadCount,
  useOperatorSession,
} from '../../application';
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
  CockpitSidebarNav,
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
  const { resolvedTheme, toggleTheme } = useAppTheme();
  const [commandOpen, setCommandOpen] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  const canAudit = canViewAuditLog(capabilities);
  const operatorDisplayName = email && email.trim().length > 0 ? email.trim() : subject;
  const operatorInitial = operatorDisplayName.charAt(0).toUpperCase() || 'O';
  const operatorRoleLabel = deriveOperatorRoleLabel(capabilities);

  const unreadQuery = useNotificationUnreadCount();
  const unreadCount = unreadQuery.data ?? 0;
  const navGroups = buildCockpitNavGroups({ unreadCount, canAudit });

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

  return (
    <div className="min-h-screen bg-background text-foreground">
      <aside className="hidden border-r border-sidebar-border bg-sidebar text-sidebar-foreground md:fixed md:inset-y-0 md:z-30 md:flex md:w-60 md:flex-col">
        <div className="flex h-13 shrink-0 items-center border-b border-sidebar-border px-4">
          <IntegrenaBrandLockup />
        </div>

        <CockpitSidebarNav
          navAriaLabel="Operations Navigation"
          navGroups={navGroups}
          activePath={activePath}
          onNavigate={onNavigate}
        />
        {sessionFooter}
      </aside>

      <Sheet open={mobileNavOpen} onOpenChange={setMobileNavOpen}>
        <SheetContent
          side="left"
          className="flex w-72 flex-col bg-sidebar p-0 text-sidebar-foreground"
        >
          <SheetHeader className="border-b border-sidebar-border px-4 py-3 text-left">
            <SheetTitle className="flex items-center text-sm">
              <IntegrenaBrandLockup />
            </SheetTitle>
            <SheetDescription className="sr-only">
              Mobile navigation for Integrena
            </SheetDescription>
          </SheetHeader>
          <CockpitSidebarNav
            navAriaLabel="Mobile Operations Navigation"
            navGroups={navGroups}
            activePath={activePath}
            onNavigate={onNavigate}
            onItemSelected={() => setMobileNavOpen(false)}
          />
          {sessionFooter}
        </SheetContent>
      </Sheet>

      <div className="flex min-h-screen min-w-0 flex-1 flex-col md:ml-60">
        <header className="sticky top-0 z-20 flex h-13 items-center justify-between gap-3 border-b border-sidebar-border bg-sidebar/95 px-4 backdrop-blur-sm sm:px-6">
          <div className="flex min-w-0 flex-1 items-center gap-2">
            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label="Open navigation menu"
              aria-expanded={mobileNavOpen}
              onClick={() => setMobileNavOpen(true)}
              className="h-8 w-8 shrink-0 md:hidden"
            >
              <Menu aria-hidden="true" className="h-4 w-4" />
            </Button>
          </div>

          <div className="flex items-center gap-2">
            <NotificationBellPopover unreadCount={unreadCount} onNavigate={onNavigate} />

            {availableOrgUnits.length > 1 ? (
              <Select value={orgUnitId} onValueChange={setOrgUnitId}>
                <SelectTrigger
                  aria-label="Operating unit scope"
                  className="h-8 w-40 font-mono text-xs"
                >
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

            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label="Toggle color theme"
              title={resolvedTheme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'}
              onClick={toggleTheme}
              className="h-8 w-8"
            >
              {resolvedTheme === 'dark' ? (
                <Sun aria-hidden="true" className="h-4 w-4" />
              ) : (
                <Moon aria-hidden="true" className="h-4 w-4" />
              )}
            </Button>
          </div>
        </header>

        <main className="mx-auto w-full max-w-[100rem] flex-1 px-6 py-7">
          {children}
        </main>
      </div>

      <OpsCommandPalette open={commandOpen} onOpenChange={setCommandOpen} onNavigate={onNavigate} />
    </div>
  );
}
