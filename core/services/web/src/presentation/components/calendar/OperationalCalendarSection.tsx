import {
  type ApiProblem,
  DataTable,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@integrena/ui';
import { CalendarOff } from 'lucide-react';
import React, { useMemo, useState } from 'react';
import {
  CalendarEventKind,
  type CreateCalendarEventCommand,
  type OperationalCalendarEvent,
} from '../../../domain';
import { AuditedActionDialog } from '../../shared';
import { AddCalendarEventSheet, CALENDAR_KIND_LABELS } from './AddCalendarEventSheet';
import { buildCalendarEventColumns } from './calendar-event-columns';

const ALL_CALENDAR_KINDS = '__ALL__';

export interface OperationalCalendarSectionProps {
  readonly events: readonly OperationalCalendarEvent[];
  readonly isLoading: boolean;
  readonly canAdmin: boolean;
  readonly isMutating: boolean;
  readonly addOpen: boolean;
  readonly onAddOpenChange: (open: boolean) => void;
  readonly deleteProblem?: ApiProblem | null;
  readonly onResetDeleteProblem?: () => void;
  readonly onCreate: (command: CreateCalendarEventCommand) => Promise<boolean>;
  readonly onDelete: (eventId: string, reason: string) => Promise<boolean>;
}

export function OperationalCalendarSection({
  events,
  isLoading,
  canAdmin,
  isMutating,
  addOpen,
  onAddOpenChange,
  deleteProblem = null,
  onResetDeleteProblem,
  onCreate,
  onDelete,
}: OperationalCalendarSectionProps): React.JSX.Element {
  const [searchQuery, setSearchQuery] = useState('');
  const [kindFilter, setKindFilter] = useState<string>(ALL_CALENDAR_KINDS);
  const [deleteTarget, setDeleteTarget] = useState<OperationalCalendarEvent | null>(null);

  const filteredEvents = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return events.filter((ev) => {
      if (kindFilter !== ALL_CALENDAR_KINDS && ev.kind !== kindFilter) {
        return false;
      }
      if (!q) return true;
      return (
        ev.name.toLowerCase().includes(q) ||
        ev.eventDate.toLowerCase().includes(q) ||
        (ev.scopeKey ?? 'organization-wide').toLowerCase().includes(q)
      );
    });
  }, [events, kindFilter, searchQuery]);

  const columns = useMemo(
    () =>
      buildCalendarEventColumns({
        canAdmin,
        isMutating,
        onRequestDelete: (ev) => {
          onResetDeleteProblem?.();
          setDeleteTarget(ev);
        },
      }),
    [canAdmin, isMutating, onResetDeleteProblem],
  );

  return (
    <>
      <DataTable
        variant="grid"
        density="comfortable"
        enableRowSelection
        columns={columns}
        data={filteredEvents}
        getRowId={(ev) => ev.id}
        isLoading={isLoading}
        ariaLabel="Operational calendar events"
        searchValue={searchQuery}
        onSearchChange={setSearchQuery}
        searchPlaceholder="Search events, dates, or scope..."
        searchAriaLabel="Search calendar events"
        hasActiveFilters={searchQuery.trim().length > 0 || kindFilter !== ALL_CALENDAR_KINDS}
        onClearFilters={() => {
          setSearchQuery('');
          setKindFilter(ALL_CALENDAR_KINDS);
        }}
        filterSlot={
          <Select value={kindFilter} onValueChange={setKindFilter}>
            <SelectTrigger aria-label="Filter calendar category" className="h-8 w-48 text-xs">
              <SelectValue placeholder="All Categories" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL_CALENDAR_KINDS}>All Categories</SelectItem>
              {Object.values(CalendarEventKind).map((kind) => (
                <SelectItem key={kind} value={kind}>
                  {CALENDAR_KIND_LABELS[kind]}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        }
        emptyIcon={<CalendarOff aria-hidden="true" className="h-6 w-6" />}
        emptyTitle="No blackout dates scheduled"
        noMatchesTitle="No calendar events match your current filter."
      />

      <AddCalendarEventSheet
        open={addOpen}
        onOpenChange={onAddOpenChange}
        isMutating={isMutating}
        onCreate={onCreate}
      />

      <AuditedActionDialog
        open={deleteTarget !== null}
        onOpenChange={(open) => {
          if (!open) {
            setDeleteTarget(null);
            onResetDeleteProblem?.();
          }
        }}
        title="Remove Calendar Event"
        description="Removing a blackout date re-enables workflows and policies gated by this calendar event."
        targetLabel="Calendar Event"
        targetId={deleteTarget ? `${deleteTarget.name} (${deleteTarget.eventDate})` : ''}
        confirmLabel="Confirm Remove"
        confirmVariant="destructive"
        reasonPlaceholder="e.g. CHG-2026-07: Advisory lifted early"
        isPending={isMutating}
        problem={deleteProblem}
        onConfirm={async ({ reason }) => {
          if (!deleteTarget) return false;
          return onDelete(deleteTarget.id, reason);
        }}
      />
    </>
  );
}
