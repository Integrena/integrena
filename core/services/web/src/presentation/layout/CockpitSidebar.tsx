import type { AppNavGroup } from '@integrena/ui';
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

/** Map Cockpit navigation definitions onto the shared @integrena/ui AppNavGroup contract. */
export function toAppNavGroups(
  navGroups: readonly CockpitNavGroup[],
  activePath: string,
  onNavigate: CockpitNavigateFn,
): readonly AppNavGroup[] {
  return navGroups.map((group) => ({
    heading: group.heading,
    items: group.items.map((item) => ({
      id: item.target.to,
      label: item.label,
      icon: item.icon,
      href: cockpitTargetToHref(item.target),
      active: isNavActive(activePath, item),
      hidden: item.hidden,
      badgeCount: item.badgeCount,
      onSelect: () => onNavigate(item.target),
    })),
  }));
}
