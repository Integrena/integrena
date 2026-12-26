import { z } from 'zod';
import { CalendarEventKind } from '../../../domain';

const CalendarEventKindSchema = z.enum([
  CalendarEventKind.PUBLIC_HOLIDAY,
  CalendarEventKind.OBSERVANCE,
  CalendarEventKind.EMERGENCY_MORATORIUM,
  CalendarEventKind.OPERATIONAL_BLACKOUT,
]);

export const OperationalCalendarEventWireSchema = z.object({
  id: z.string(),
  event_date: z.string(),
  kind: CalendarEventKindSchema,
  name: z.string(),
  scope_key: z.string().nullable(),
  is_active: z.boolean(),
  created_at_utc: z.string(),
});

export const OperationalCalendarEventListWireSchema = z.object({
  items: z.array(OperationalCalendarEventWireSchema),
});

export const DeleteCalendarEventWireSchema = z.object({
  deleted: z.boolean(),
  event_id: z.string(),
});
