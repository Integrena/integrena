/** Root GridTwin Studio shell composing Sidebar, HeaderBar, and active Studio page. */

import * as React from 'react';
import { toast } from 'sonner';
import { Toaster } from '@integrena/ui';
import { useTwinMutations } from '@/application/use-twin-queries';
import type { StudioView } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import { AppHeaderBar } from '@/presentation/components/AppHeaderBar';
import { AppSidebar } from '@/presentation/components/AppSidebar';
import { GridOverviewPage } from '@/presentation/pages/GridOverviewPage';
import { VerificationPage } from '@/presentation/pages/VerificationPage';
import { ScenariosPage } from '@/presentation/pages/ScenariosPage';
import { UtilitySystemsPage } from '@/presentation/pages/UtilitySystemsPage';
import { HistoricalBackfillPage } from '@/presentation/pages/HistoricalBackfillPage';

const VALID_VIEWS: readonly StudioView[] = [
  'overview',
  'scenarios',
  'systems',
  'backfill',
  'verification',
];

function isStudioView(value: string | null): value is StudioView {
  return value !== null && (VALID_VIEWS as readonly string[]).includes(value);
}

function readInitialView(): StudioView {
  if (typeof window === 'undefined') return 'overview';
  const param = new URLSearchParams(window.location.search).get('view');
  return isStudioView(param) ? param : 'overview';
}

export function GridTwinApp({ initialView }: { readonly initialView?: StudioView }) {
  const [activeView, setActiveView] = React.useState<StudioView>(
    () => initialView ?? readInitialView(),
  );
  const { resetAll } = useTwinMutations();

  const handleSelectView = (view: StudioView) => {
    setActiveView(view);
    if (typeof window !== 'undefined' && window.history?.replaceState) {
      const url = new URL(window.location.href);
      url.searchParams.set('view', view);
      window.history.replaceState(null, '', url.toString());
    }
  };

  const handleReset = (onSuccess?: () => void) => {
    resetAll.mutate(undefined, {
      onSuccess: () => {
        toast.success('Virtual utility reset to deterministic seed t=0.');
        onSuccess?.();
      },
      onError: (err) => {
        toast.error(formatTwinError(err));
      },
    });
  };

  return (
    <div className="flex min-h-screen bg-background text-foreground">
      <AppSidebar
        activeView={activeView}
        onSelectView={handleSelectView}
        onResetAll={handleReset}
        isResetting={resetAll.isPending}
        resetError={resetAll.error instanceof Error ? resetAll.error.message : null}
      />

      <div className="flex min-w-0 flex-1 flex-col">
        <AppHeaderBar />
        <main className="mx-auto w-full max-w-7xl flex-1 p-6">
          {activeView === 'overview' ? <GridOverviewPage /> : null}
          {activeView === 'scenarios' ? <ScenariosPage /> : null}
          {activeView === 'systems' ? <UtilitySystemsPage /> : null}
          {activeView === 'backfill' ? <HistoricalBackfillPage /> : null}
          {activeView === 'verification' ? <VerificationPage /> : null}
        </main>
      </div>
      <Toaster richColors position="bottom-right" />
    </div>
  );
}
