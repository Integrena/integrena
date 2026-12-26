import { Button, PageHeader } from '@integrena/ui';
import { useIsFetching, useQueryClient } from '@tanstack/react-query';
import { Plus, RefreshCw } from 'lucide-react';
import React, { useState } from 'react';
import {
  opsQueryKeys,
  useCalendarEvents,
  useCreateCalendarEvent,
  useDeleteCalendarEvent,
  useOperatorSession,
} from '../../application';
import {
  canExecuteReplay,
  canOperateCockpit,
  type CreateCalendarEventCommand,
} from '../../domain';
import { OperationalCalendarSection } from '../components/calendar/OperationalCalendarSection';
import { ApiProblemBanner } from '../shared';

export function CalendarPage(): React.JSX.Element {
  const queryClient = useQueryClient();
  const { capabilities, orgUnitId, subject } = useOperatorSession();
  const canOperate = canOperateCockpit(capabilities);
  const canAdmin = canExecuteReplay(capabilities);

  const [addOpen, setAddOpen] = useState(false);

  const calendarQuery = useCalendarEvents({ activeOnly: true });
  const createEvent = useCreateCalendarEvent();
  const deleteEvent = useDeleteCalendarEvent();

  const isFetchingCalendar =
    useIsFetching({ queryKey: opsQueryKeys.calendarEventsPrefix(orgUnitId, subject) }) > 0;

  return (
    <div className="space-y-6">
      <PageHeader
        title="Calendar"
        description="Organization-wide and scoped public holidays, observances, moratoriums, and operational blackouts."
        actions={
          <>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={isFetchingCalendar}
              className="h-8 gap-1.5 text-xs"
              onClick={() => {
                void queryClient.invalidateQueries({
                  queryKey: opsQueryKeys.calendarEventsPrefix(orgUnitId, subject),
                });
              }}
            >
              <RefreshCw
                aria-hidden="true"
                className={`h-3.5 w-3.5 ${isFetchingCalendar ? 'animate-spin' : ''}`}
              />
              <span>Refresh</span>
            </Button>
            {canOperate ? (
              <Button
                type="button"
                size="sm"
                className="h-8 gap-1.5 text-xs"
                onClick={() => setAddOpen(true)}
              >
                <Plus aria-hidden="true" className="h-3.5 w-3.5" />
                <span>Add Calendar Event</span>
              </Button>
            ) : null}
          </>
        }
      />

      <ApiProblemBanner
        problem={calendarQuery.problem}
        onRetry={() => {
          void calendarQuery.refetch();
        }}
      />

      <OperationalCalendarSection
        events={calendarQuery.data ?? []}
        isLoading={calendarQuery.isLoading}
        canAdmin={canAdmin}
        isMutating={createEvent.isPending || deleteEvent.isPending}
        addOpen={addOpen}
        onAddOpenChange={setAddOpen}
        deleteProblem={deleteEvent.data && !deleteEvent.data.ok ? deleteEvent.data.error : null}
        onResetDeleteProblem={() => deleteEvent.reset()}
        onCreate={async (cmd: CreateCalendarEventCommand) => {
          try {
            return (await createEvent.mutateAsync(cmd)).ok;
          } catch {
            return false;
          }
        }}
        onDelete={async (eventId, reason) => {
          try {
            return (await deleteEvent.mutateAsync({ eventId, reason })).ok;
          } catch {
            return false;
          }
        }}
      />
    </div>
  );
}
