import { Badge } from '@integrena/ui';
import {
  AlertTriangle,
  Bell,
  Cable,
  CalendarDays,
  Database,
  LayoutDashboard,
  Scale,
  ShieldCheck,
  Workflow,
} from 'lucide-react';
import React from 'react';
import {
  type CockpitNavigateFn,
  type CockpitNavTarget,
  cockpitTargetToHref,
} from '../shared';

export interface CockpitNavItem {
  readonly target: CockpitNavTarget;
  readonly label: string;
  readonly icon: React.ReactNode;
  readonly hidden?: boolean;
  readonly badgeCount?: number;
  readonly matchPrefixes?: readonly string[];
}

export interface CockpitNavGroup {
  readonly heading: string;
  readonly items: readonly CockpitNavItem[];
}

const DATA_WORKSPACE_PREFIXES = ['/explorer', '/batches', '/extractions', '/lineage'] as const;

export function buildCockpitNavGroups(options: {
  readonly unreadCount: number;
  readonly canAudit: boolean;
}): readonly CockpitNavGroup[] {
  return [
    {
      heading: 'Overview',
      items: [
        {
          target: { to: '/' },
          label: 'Dashboard',
          icon: <LayoutDashboard aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/notifications' },
          label: 'Notifications',
          icon: <Bell aria-hidden="true" className="h-4 w-4" />,
          badgeCount: options.unreadCount > 0 ? options.unreadCount : undefined,
        },
      ],
    },
    {
      heading: 'Integration',
      items: [
        {
          target: { to: '/connections' },
          label: 'Connections',
          icon: <Cable aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/workflows' },
          label: 'Workflows',
          icon: <Workflow aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/explorer' },
          label: 'Data',
          icon: <Database aria-hidden="true" className="h-4 w-4" />,
          matchPrefixes: DATA_WORKSPACE_PREFIXES,
        },
        {
          target: { to: '/quarantine' },
          label: 'Quarantine',
          icon: <AlertTriangle aria-hidden="true" className="h-4 w-4" />,
        },
      ],
    },
    {
      heading: 'Operations',
      items: [
        {
          target: { to: '/policies' },
          label: 'Policies',
          icon: <Scale aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/calendar' },
          label: 'Calendar',
          icon: <CalendarDays aria-hidden="true" className="h-4 w-4" />,
        },
        {
          target: { to: '/audit-log' },
          label: 'Audit Log',
          icon: <ShieldCheck aria-hidden="true" className="h-4 w-4" />,
          hidden: !options.canAudit,
        },
      ],
    },
  ];
}

function matchesPrefix(activePath: string, prefix: string): boolean {
  if (prefix === '/') {
    return activePath === '/';
  }
  return activePath === prefix || activePath.startsWith(`${prefix}/`);
}

function isNavActive(activePath: string, item: CockpitNavItem): boolean {
  if (item.matchPrefixes) {
    return item.matchPrefixes.some((prefix) => matchesPrefix(activePath, prefix));
  }
  return matchesPrefix(activePath, item.target.to);
}

export interface CockpitSidebarNavProps {
  readonly navAriaLabel: string;
  readonly navGroups: readonly CockpitNavGroup[];
  readonly activePath: string;
  readonly onNavigate: CockpitNavigateFn;
  readonly onItemSelected?: () => void;
}

export function CockpitSidebarNav({
  navAriaLabel,
  navGroups,
  activePath,
  onNavigate,
  onItemSelected,
}: CockpitSidebarNavProps): React.JSX.Element {
  const handleLinkClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    target: CockpitNavTarget,
  ) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) {
      return;
    }
    event.preventDefault();
    onItemSelected?.();
    onNavigate(target);
  };

  return (
    <nav
      aria-label={navAriaLabel}
      className="scrollbar-thin flex-1 space-y-5 overflow-y-auto px-3 py-4"
    >
      {navGroups.map((group) => {
        const visibleItems = group.items.filter((item) => !item.hidden);
        if (visibleItems.length === 0) {
          return null;
        }
        return (
          <div key={group.heading} className="space-y-0.5">
            <div className="px-2.5 pb-1 text-[0.6875rem] font-semibold uppercase tracking-wider text-muted-foreground/75">
              {group.heading}
            </div>
            {visibleItems.map((item) => {
              const href = cockpitTargetToHref(item.target);
              const active = isNavActive(activePath, item);
              return (
                <a
                  key={item.target.to}
                  href={href}
                  aria-current={active ? 'page' : undefined}
                  onClick={(event) => handleLinkClick(event, item.target)}
                  className={`group relative flex w-full items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-left text-sm leading-5 transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sidebar-ring ${
                    active
                      ? 'bg-primary/20 font-semibold text-brand-ink before:absolute before:inset-y-1 before:left-0 before:w-[3px] before:rounded-r-full before:bg-primary'
                      : 'font-normal text-sidebar-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground'
                  }`}
                >
                  <span className="flex min-w-0 items-center gap-2.5">
                    <span
                      className={
                        active
                          ? 'text-primary'
                          : 'text-muted-foreground/85 transition-colors group-hover:text-foreground'
                      }
                    >
                      {item.icon}
                    </span>
                    <span className="truncate">{item.label}</span>
                  </span>
                  {item.badgeCount !== undefined ? (
                    <Badge
                      variant="destructive"
                      className="h-4.5 min-w-4.5 shrink-0 justify-center rounded-full px-1.5 text-[0.6875rem]"
                    >
                      {item.badgeCount > 99 ? '99+' : item.badgeCount}
                    </Badge>
                  ) : null}
                </a>
              );
            })}
          </div>
        );
      })}
    </nav>
  );
}
