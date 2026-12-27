import { Menu } from 'lucide-react';
import * as React from 'react';
import { cn } from '../../lib/utils';
import { type AppNavGroup, AppSidebarNav } from './app-sidebar-nav';
import { Button } from './button';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetHeader,
  SheetTitle,
} from './sheet';

export interface AppShellProps {
  readonly brand: React.ReactNode;
  readonly navGroups: readonly AppNavGroup[];
  readonly navAriaLabel?: string;
  readonly mobileNavAriaLabel?: string;
  readonly mobileNavDescription?: string;
  readonly sidebarFooter?: React.ReactNode;
  readonly headerLeft?: React.ReactNode;
  readonly headerRight?: React.ReactNode;
  readonly overlay?: React.ReactNode;
  readonly mainClassName?: string;
  readonly children: React.ReactNode;
}

/** Shared Integrena Enterprise Application Shell (fixed sidebar, mobile drawer, sticky h-13 header). */
export function AppShell({
  brand,
  navGroups,
  navAriaLabel = 'Primary Navigation',
  mobileNavAriaLabel = 'Mobile Navigation',
  mobileNavDescription = 'Mobile navigation drawer',
  sidebarFooter,
  headerLeft,
  headerRight,
  overlay,
  mainClassName,
  children,
}: AppShellProps): React.JSX.Element {
  const [mobileNavOpen, setMobileNavOpen] = React.useState(false);

  return (
    <div className="min-h-screen bg-background text-foreground">
      <aside className="hidden border-r border-sidebar-border bg-sidebar text-sidebar-foreground md:fixed md:inset-y-0 md:z-30 md:flex md:w-60 md:flex-col">
        <div className="flex h-13 shrink-0 items-center border-b border-sidebar-border px-4">
          {brand}
        </div>
        <AppSidebarNav navAriaLabel={navAriaLabel} navGroups={navGroups} />
        {sidebarFooter}
      </aside>

      <Sheet open={mobileNavOpen} onOpenChange={setMobileNavOpen}>
        <SheetContent
          side="left"
          className="flex w-72 flex-col bg-sidebar p-0 text-sidebar-foreground"
        >
          <SheetHeader className="border-b border-sidebar-border px-4 py-3 text-left">
            <SheetTitle className="flex items-center text-sm">{brand}</SheetTitle>
            <SheetDescription className="sr-only">{mobileNavDescription}</SheetDescription>
          </SheetHeader>
          <AppSidebarNav
            navAriaLabel={mobileNavAriaLabel}
            navGroups={navGroups}
            onItemSelected={() => setMobileNavOpen(false)}
          />
          {sidebarFooter}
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
            {headerLeft}
          </div>

          {headerRight ? <div className="flex items-center gap-2">{headerRight}</div> : null}
        </header>

        <main className={cn('mx-auto w-full max-w-[100rem] flex-1 px-6 py-7', mainClassName)}>
          {children}
        </main>
      </div>

      {overlay}
    </div>
  );
}
