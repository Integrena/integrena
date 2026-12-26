import {
  Button,
  Input,
  Label,
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@integrena/ui';
import React, { useEffect, useId, useState } from 'react';
import {
  CalendarEventKind,
  type CalendarEventKindValue,
  type CreateCalendarEventCommand,
} from '../../../domain';

export const CALENDAR_KIND_LABELS: Readonly<Record<CalendarEventKindValue, string>> = {
  [CalendarEventKind.PUBLIC_HOLIDAY]: 'Public Holiday',
  [CalendarEventKind.OBSERVANCE]: 'Observance',
  [CalendarEventKind.EMERGENCY_MORATORIUM]: 'Emergency Moratorium',
  [CalendarEventKind.OPERATIONAL_BLACKOUT]: 'Operational Blackout',
};

function todayIsoDate(): string {
  return new Date().toISOString().slice(0, 10);
}

const DEFAULT_CALENDAR_REASON = 'Added operational blackout date';

export interface AddCalendarEventSheetProps {
  readonly open: boolean;
  readonly onOpenChange: (open: boolean) => void;
  readonly isMutating: boolean;
  readonly onCreate: (command: CreateCalendarEventCommand) => Promise<boolean>;
}

export function AddCalendarEventSheet({
  open,
  onOpenChange,
  isMutating,
  onCreate,
}: AddCalendarEventSheetProps): React.JSX.Element {
  const idPrefix = useId();
  const dateId = `${idPrefix}-date`;
  const kindId = `${idPrefix}-kind`;
  const nameId = `${idPrefix}-name`;
  const scopeId = `${idPrefix}-scope`;
  const reasonId = `${idPrefix}-reason`;

  const [eventDate, setEventDate] = useState(todayIsoDate);
  const [kind, setKind] = useState<CalendarEventKindValue>(CalendarEventKind.PUBLIC_HOLIDAY);
  const [name, setName] = useState('');
  const [scopeKey, setScopeKey] = useState('');
  const [reason, setReason] = useState(DEFAULT_CALENDAR_REASON);
  const [formError, setFormError] = useState<string | null>(null);

  useEffect(() => {
    if (!open) {
      setEventDate(todayIsoDate());
      setKind(CalendarEventKind.PUBLIC_HOLIDAY);
      setName('');
      setScopeKey('');
      setReason(DEFAULT_CALENDAR_REASON);
      setFormError(null);
    }
  }, [open]);

  const handleOpenChange = (next: boolean): void => {
    if (!next && isMutating) return;
    onOpenChange(next);
  };

  const handleSubmit = async (e: React.FormEvent): Promise<void> => {
    e.preventDefault();
    setFormError(null);
    if (!eventDate.trim() || !name.trim()) {
      setFormError('Date and Event Name are required.');
      return;
    }
    if (reason.trim().length < 5) {
      setFormError('Audit reason must be at least 5 characters.');
      return;
    }
    const ok = await onCreate({
      eventDate: eventDate.trim(),
      kind,
      name: name.trim(),
      scopeKey: scopeKey.trim() || null,
      isActive: true,
      reason: reason.trim(),
    });
    if (ok) {
      onOpenChange(false);
    }
  };

  return (
    <Sheet open={open} onOpenChange={handleOpenChange}>
      <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
        <SheetHeader className="border-b border-border px-6 py-4 pr-12 text-left">
          <SheetTitle>Add Calendar Event</SheetTitle>
          <SheetDescription>
            Schedule an organization-wide or scoped holiday, observance, moratorium, or blackout.
          </SheetDescription>
        </SheetHeader>
        <form onSubmit={(e) => void handleSubmit(e)} className="flex min-h-0 flex-1 flex-col">
          <div className="scrollbar-thin flex-1 space-y-4 overflow-y-auto px-6 py-5">
            <div className="space-y-1.5">
              <Label htmlFor={dateId}>Date (YYYY-MM-DD)</Label>
              <Input
                id={dateId}
                type="date"
                value={eventDate}
                onChange={(e) => setEventDate(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={kindId}>Category</Label>
              <Select
                value={kind}
                onValueChange={(val) => setKind(val as CalendarEventKindValue)}
              >
                <SelectTrigger id={kindId}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  {Object.values(CalendarEventKind).map((k) => (
                    <SelectItem key={k} value={k}>
                      {CALENDAR_KIND_LABELS[k]}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={nameId}>Event Name</Label>
              <Input
                id={nameId}
                value={name}
                placeholder="e.g. Independence Day / Regional Heat Advisory"
                onChange={(e) => setName(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={scopeId}>Scope Key (Optional)</Label>
              <Input
                id={scopeId}
                value={scopeKey}
                placeholder="Leave blank for organization-wide"
                onChange={(e) => setScopeKey(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor={reasonId}>Audit Reason</Label>
              <Input
                id={reasonId}
                value={reason}
                onChange={(e) => setReason(e.target.value)}
              />
            </div>
            {formError ? (
              <p
                role="alert"
                className="rounded-md border border-status-critical-border bg-status-critical-bg px-3 py-2 text-xs font-medium text-status-critical-fg"
              >
                {formError}
              </p>
            ) : null}
          </div>
          <SheetFooter className="border-t border-border bg-muted/20 px-6 py-3">
            <Button
              type="button"
              variant="outline"
              disabled={isMutating}
              onClick={() => handleOpenChange(false)}
            >
              Cancel
            </Button>
            <Button type="submit" disabled={isMutating}>
              {isMutating ? 'Adding...' : 'Add Event'}
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  );
}
