import type { ApiProblem, HttpClientPort, Result } from '@integrena/ui/network';
import type { FrontendLoggerPort } from '@integrena/ui/observability';
import type { CreateCalendarEventCommand, OperationalCalendarEvent } from '../../../domain';
import type { ListCalendarEventsParams } from '../../../ports';
import { parseAndMapResult } from '../parse-wire';
import {
  DeleteCalendarEventWireSchema,
  OperationalCalendarEventListWireSchema,
  OperationalCalendarEventWireSchema,
} from '../schemas';

function mapCalendarEvent(
  ev: ReturnType<typeof OperationalCalendarEventWireSchema.parse>,
): OperationalCalendarEvent {
  return {
    id: ev.id,
    eventDate: ev.event_date,
    kind: ev.kind,
    name: ev.name,
    scopeKey: ev.scope_key,
    isActive: ev.is_active,
    createdAtUtc: ev.created_at_utc,
  };
}

export class CalendarHttpClient {
  private readonly http: HttpClientPort;
  private readonly logger?: FrontendLoggerPort;

  constructor(http: HttpClientPort, logger?: FrontendLoggerPort) {
    this.http = http;
    this.logger = logger;
  }

  public async listCalendarEvents(
    params?: ListCalendarEventsParams,
    signal?: AbortSignal,
  ): Promise<Result<readonly OperationalCalendarEvent[], ApiProblem>> {
    const raw = await this.http.get<unknown>('/api/v1/calendar/events', {
      signal,
      params: {
        start_date: params?.startDate,
        end_date: params?.endDate,
        active_only: params?.activeOnly,
      },
    });
    return parseAndMapResult(
      raw,
      OperationalCalendarEventListWireSchema,
      (w) => w.items.map((ev) => mapCalendarEvent(ev)),
      'GET /api/v1/calendar/events',
      this.logger,
    );
  }

  public async createCalendarEvent(
    command: CreateCalendarEventCommand,
  ): Promise<Result<OperationalCalendarEvent, ApiProblem>> {
    const raw = await this.http.post<unknown>('/api/v1/calendar/events', {
      event_date: command.eventDate,
      kind: command.kind,
      name: command.name,
      scope_key: command.scopeKey ?? null,
      is_active: command.isActive ?? true,
      reason: command.reason,
    });
    return parseAndMapResult(
      raw,
      OperationalCalendarEventWireSchema,
      (w) => mapCalendarEvent(w),
      'POST /api/v1/calendar/events',
      this.logger,
      201,
    );
  }

  public async deleteCalendarEvent(
    eventId: string,
    reason: string,
  ): Promise<Result<void, ApiProblem>> {
    const raw = await this.http.delete<unknown>(
      `/api/v1/calendar/events/${encodeURIComponent(eventId)}`,
      { params: { reason } },
    );
    return parseAndMapResult(
      raw,
      DeleteCalendarEventWireSchema,
      () => undefined,
      'DELETE /api/v1/calendar/events/{id}',
      this.logger,
    );
  }
}
