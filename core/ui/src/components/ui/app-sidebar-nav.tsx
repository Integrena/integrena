import * as React from 'react';
import { cn } from '../../lib/utils';
import { Badge } from './badge';

export interface AppNavItem {
  readonly id: string;
  readonly label: string;
  readonly icon: React.ReactNode;
  readonly active?: boolean;
  readonly href?: string;
  readonly hidden?: boolean;
  readonly badgeCount?: number;
  readonly onSelect: () => void;
}

export interface AppNavGroup {
  readonly heading: string;
  readonly items: readonly AppNavItem[];
}

export interface AppSidebarNavProps {
  readonly navAriaLabel: string;
  readonly navGroups: readonly AppNavGroup[];
  readonly onItemSelected?: () => void;
}

function getNavItemClassName(active: boolean): string {
  return cn(
    'group relative flex w-full cursor-pointer items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-left text-sm leading-5 transition-colors',
    'focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-sidebar-ring',
    active
      ? 'bg-primary/20 font-semibold text-brand-ink before:absolute before:inset-y-1 before:left-0 before:w-[3px] before:rounded-r-full before:bg-primary'
      : 'font-normal text-sidebar-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground',
  );
}

function renderNavItemContent(item: AppNavItem, active: boolean): React.JSX.Element {
  return (
    <>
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
    </>
  );
}

export function AppSidebarNav({
  navAriaLabel,
  navGroups,
  onItemSelected,
}: AppSidebarNavProps): React.JSX.Element {
  const handleAnchorClick = (
    event: React.MouseEvent<HTMLAnchorElement>,
    item: AppNavItem,
  ) => {
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey || event.button !== 0) {
      return;
    }
    event.preventDefault();
    onItemSelected?.();
    item.onSelect();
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
              const active = Boolean(item.active);
              const className = getNavItemClassName(active);
              if (item.href !== undefined) {
                return (
                  <a
                    key={item.id}
                    href={item.href}
                    aria-current={active ? 'page' : undefined}
                    onClick={(event) => handleAnchorClick(event, item)}
                    className={className}
                  >
                    {renderNavItemContent(item, active)}
                  </a>
                );
              }
              return (
                <button
                  key={item.id}
                  type="button"
                  aria-current={active ? 'page' : undefined}
                  onClick={() => {
                    onItemSelected?.();
                    item.onSelect();
                  }}
                  className={className}
                >
                  {renderNavItemContent(item, active)}
                </button>
              );
            })}
          </div>
        );
      })}
    </nav>
  );
}
