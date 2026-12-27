/** Sidebar footer slot for GridTwin inside @integrena/ui AppShell (Cockpit link + Reset dialog). */

import { ExternalLink, RotateCcw } from 'lucide-react';
import * as React from 'react';
import { Button, ConfirmActionDialog } from '@integrena/ui';

const COCKPIT_URL = import.meta.env.VITE_COCKPIT_URL || 'http://localhost:5173';

export interface GridTwinSidebarFooterProps {
  readonly onResetAll: (onSuccess?: () => void) => void;
  readonly isResetting: boolean;
  readonly resetError: string | null;
}

export function GridTwinSidebarFooter({
  onResetAll,
  isResetting,
  resetError,
}: GridTwinSidebarFooterProps): React.JSX.Element {
  const [confirmResetOpen, setConfirmResetOpen] = React.useState(false);

  return (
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
    </div>
  );
}
