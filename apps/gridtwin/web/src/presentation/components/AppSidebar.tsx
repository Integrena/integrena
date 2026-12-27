/** Left navigation rail for GridTwin Studio (5 primary views + Cockpit link + Reset). */

import {
  Activity,
  Clock,
  ExternalLink,
  FlaskConical,
  RotateCcw,
  Scale,
  ServerCog,
  Zap,
} from 'lucide-react';
import * as React from 'react';
import { Badge, Button, ConfirmActionDialog, cn } from '@integrena/ui';
import type { StudioView } from '@/domain/twin-models';

interface NavItem {
  readonly view: StudioView;
  readonly label: string;
  readonly icon: React.ComponentType<{ className?: string }>;
}

const NAV_ITEMS: readonly NavItem[] = [
  { view: 'overview', label: 'Grid Overview', icon: Activity },
  { view: 'systems', label: 'Utility Systems', icon: ServerCog },
  { view: 'scenarios', label: 'Scenarios', icon: FlaskConical },
  { view: 'backfill', label: 'Historical Backfill', icon: Clock },
  { view: 'verification', label: 'Verification', icon: Scale },
];

const COCKPIT_URL = import.meta.env.VITE_COCKPIT_URL || 'http://localhost:5173';

export interface AppSidebarProps {
  readonly activeView: StudioView;
  readonly onSelectView: (view: StudioView) => void;
  readonly onResetAll: (onSuccess?: () => void) => void;
  readonly isResetting: boolean;
  readonly resetError: string | null;
}

export function AppSidebar({
  activeView,
  onSelectView,
  onResetAll,
  isResetting,
  resetError,
}: AppSidebarProps) {
  const [confirmResetOpen, setConfirmResetOpen] = React.useState(false);

  return (
    <aside className="flex w-60 shrink-0 flex-col border-r border-sidebar-border bg-sidebar text-sidebar-foreground">
      <div className="flex items-center gap-2.5 border-b border-sidebar-border px-4 py-4">
        <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-primary text-primary-foreground">
          <Zap aria-hidden="true" className="h-4 w-4" />
        </div>
        <div className="min-w-0">
          <div className="truncate text-sm font-semibold text-foreground">GridTwin Studio</div>
          <Badge variant="warning" className="mt-0.5 text-[10px]">
            NON-PRODUCTION
          </Badge>
        </div>
      </div>

      <nav aria-label="GridTwin Studio views" className="flex-1 space-y-1 p-3">
        {NAV_ITEMS.map(({ view, label, icon: Icon }) => {
          const isActive = activeView === view;
          return (
            <button
              key={view}
              type="button"
              aria-current={isActive ? 'page' : undefined}
              onClick={() => onSelectView(view)}
              className={cn(
                'flex w-full cursor-pointer items-center gap-2.5 rounded-md px-3 py-2 text-left text-sm font-medium transition-colors',
                'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sidebar-ring',
                isActive
                  ? 'bg-sidebar-accent text-sidebar-accent-foreground font-semibold'
                  : 'text-sidebar-foreground hover:bg-sidebar-accent/60 hover:text-foreground',
              )}
            >
              <Icon aria-hidden="true" className="h-4 w-4 shrink-0" />
              <span className="truncate">{label}</span>
            </button>
          );
        })}
      </nav>

      <div className="space-y-2 border-t border-sidebar-border p-3">
        <a
          href={COCKPIT_URL}
          target="_blank"
          rel="noreferrer"
          className="flex items-center justify-between rounded-md border border-border bg-background px-3 py-2 text-xs font-medium text-foreground transition-colors hover:bg-accent"
        >
          <span>Integrena Cockpit</span>
          <ExternalLink aria-hidden="true" className="h-3.5 w-3.5 text-muted-foreground" />
        </a>
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="w-full justify-start text-destructive hover:text-destructive"
          onClick={() => setConfirmResetOpen(true)}
        >
          <RotateCcw aria-hidden="true" className="mr-2 h-3.5 w-3.5" />
          Reset Virtual Utility
        </Button>
      </div>

      <ConfirmActionDialog
        open={confirmResetOpen}
        onOpenChange={setConfirmResetOpen}
        title="Reset Virtual Utility to Seed t=0?"
        description="This clears all active scenarios, Verification records, backfill jobs, open breakers, and chaos overrides across all 10 utility systems."
        confirmLabel="Reset World"
        pendingLabel="Resetting..."
        isPending={isResetting}
        errorMessage={resetError}
        onConfirm={() => {
          onResetAll(() => setConfirmResetOpen(false));
        }}
      />
    </aside>
  );
}
