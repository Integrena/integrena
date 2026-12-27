/** Root GridTwin application composing the shared @integrena/ui AppShell and 5 functional views. */

import { Activity, Clock, FlaskConical, Scale, ServerCog, Zap } from 'lucide-react';
import * as React from 'react';
import { toast } from 'sonner';
import { type AppNavGroup, AppShell, Badge, Toaster, useAppTheme } from '@integrena/ui';
import { useTwinMutations } from '@/application/use-twin-queries';
import type { StudioView } from '@/domain/twin-models';
import { formatTwinError } from '@/ports/twin-client';
import {
  GridTwinClockPill,
  GridTwinHeaderActions,
} from '@/presentation/components/GridTwinHeaderControls';
import { GridTwinSidebarFooter } from '@/presentation/components/GridTwinSidebarFooter';
import { GridOverviewPage } from '@/presentation/pages/GridOverviewPage';
import { HistoricalBackfillPage } from '@/presentation/pages/HistoricalBackfillPage';
import { ScenariosPage } from '@/presentation/pages/ScenariosPage';
import { UtilitySystemsPage } from '@/presentation/pages/UtilitySystemsPage';
import { VerificationPage } from '@/presentation/pages/VerificationPage';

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

function GridTwinBrandLockup(): React.JSX.Element {
  return (
    <div className="flex min-w-0 items-center gap-2">
      <span className="flex h-6 w-6 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground">
        <Zap aria-hidden="true" className="h-3.5 w-3.5" />
      </span>
      <span className="truncate text-sm font-semibold tracking-tight text-foreground">
        GridTwin
      </span>
      <Badge variant="warning" className="shrink-0 px-1.5 py-0 text-[10px]">
        SANDBOX
      </Badge>
    </div>
  );
}

export function GridTwinApp({ initialView }: { readonly initialView?: StudioView }) {
  const [activeView, setActiveView] = React.useState<StudioView>(
    () => initialView ?? readInitialView(),
  );
  const { resolvedTheme } = useAppTheme();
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

  const navGroups: readonly AppNavGroup[] = [
    {
      heading: 'Overview',
      items: [
        {
          id: 'overview',
          label: 'Grid Overview',
          icon: <Activity aria-hidden="true" className="h-4 w-4" />,
          active: activeView === 'overview',
          onSelect: () => handleSelectView('overview'),
        },
      ],
    },
    {
      heading: 'Simulation',
      items: [
        {
          id: 'systems',
          label: 'Utility Systems',
          icon: <ServerCog aria-hidden="true" className="h-4 w-4" />,
          active: activeView === 'systems',
          onSelect: () => handleSelectView('systems'),
        },
        {
          id: 'scenarios',
          label: 'Scenarios',
          icon: <FlaskConical aria-hidden="true" className="h-4 w-4" />,
          active: activeView === 'scenarios',
          onSelect: () => handleSelectView('scenarios'),
        },
        {
          id: 'backfill',
          label: 'Historical Backfill',
          icon: <Clock aria-hidden="true" className="h-4 w-4" />,
          active: activeView === 'backfill',
          onSelect: () => handleSelectView('backfill'),
        },
      ],
    },
    {
      heading: 'Verification',
      items: [
        {
          id: 'verification',
          label: 'Verification',
          icon: <Scale aria-hidden="true" className="h-4 w-4" />,
          active: activeView === 'verification',
          onSelect: () => handleSelectView('verification'),
        },
      ],
    },
  ];

  return (
    <AppShell
      brand={<GridTwinBrandLockup />}
      navGroups={navGroups}
      navAriaLabel="GridTwin Navigation"
      mobileNavAriaLabel="Mobile GridTwin Navigation"
      mobileNavDescription="Mobile navigation for GridTwin"
      headerLeft={<GridTwinClockPill />}
      headerRight={<GridTwinHeaderActions />}
      sidebarFooter={
        <GridTwinSidebarFooter
          onResetAll={handleReset}
          isResetting={resetAll.isPending}
          resetError={resetAll.error instanceof Error ? resetAll.error.message : null}
        />
      }
      overlay={<Toaster richColors position="bottom-right" theme={resolvedTheme} />}
    >
      {activeView === 'overview' ? <GridOverviewPage /> : null}
      {activeView === 'scenarios' ? <ScenariosPage /> : null}
      {activeView === 'systems' ? <UtilitySystemsPage /> : null}
      {activeView === 'backfill' ? <HistoricalBackfillPage /> : null}
      {activeView === 'verification' ? <VerificationPage /> : null}
    </AppShell>
  );
}
