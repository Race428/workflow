import {
  type CreateEventParams,
  type CreateEventRequest,
  type Event,
  type EventResult,
  EventSchema,
  EventTypeSchema,
  HookSchema,
  type ListEventsByCorrelationIdParams,
  type ListEventsParams,
  type PaginatedResponse,
  PaginatedResponseSchema,
  StepSchema,
  WorkflowRunSchema,
} from '@workflow/world';
import z from 'zod';
import type { APIConfig } from './utils.js';
import {
  DEFAULT_RESOLVE_DATA_OPTION,
  dateToStringReplacer,
  makeRequest,
} from './utils.js';

// Helper to filter event data based on resolveData setting
function filterEventData(event: any, resolveData: 'none' | 'all'): Event {
  if (resolveData === 'none') {
    const { eventData: _eventData, ...rest } = event;
    return rest;
  }
  return event;
}

// Schema for EventResult returned by events.create
const EventResultSchema = z.object({
  event: EventSchema,
  run: WorkflowRunSchema.optional(),
  step: StepSchema.optional(),
  hook: HookSchema.optional(),
});

// Would usually "EventSchema.omit({ eventData: true })" but that doesn't work
// on zod unions. Re-creating the schema manually.
const EventWithRefsSchema = z.object({
  eventId: z.string(),
  runId: z.string(),
  eventType: EventTypeSchema,
  correlationId: z.string().optional(),
  eventDataRef: z.any().optional(),
  createdAt: z.coerce.date(),
});

// Functions
export async function getWorkflowRunEvents(
  params: ListEventsParams | ListEventsByCorrelationIdParams,
  config?: APIConfig
): Promise<PaginatedResponse<Event>> {
  const searchParams = new URLSearchParams();

  const { pagination, resolveData = DEFAULT_RESOLVE_DATA_OPTION } = params;
  let runId: string | undefined;
  let correlationId: string | undefined;
  if ('runId' in params) {
    runId = params.runId;
  } else {
    correlationId = params.correlationId;
  }

  if (!runId && !correlationId) {
    throw new Error('Either runId or correlationId must be provided');
  }

  if (pagination?.limit) searchParams.set('limit', pagination.limit.toString());
  if (pagination?.cursor) searchParams.set('cursor', pagination.cursor);
  if (pagination?.sortOrder)
    searchParams.set('sortOrder', pagination.sortOrder);
  if (correlationId) searchParams.set('correlationId', correlationId);
  const remoteRefBehavior = resolveData === 'none' ? 'lazy' : 'resolve';
  searchParams.set('remoteRefBehavior', remoteRefBehavior);

  const queryString = searchParams.toString();
  const query = queryString ? `?${queryString}` : '';
  const endpoint = correlationId
    ? `/v1/events${query}`
    : `/v1/runs/${runId}/events${query}`;

  const response = (await makeRequest({
    endpoint,
    options: { method: 'GET' },
    config,
    schema: PaginatedResponseSchema(
      remoteRefBehavior === 'lazy' ? EventWithRefsSchema : EventSchema
    ),
  })) as PaginatedResponse<Event>;

  return {
    ...response,
    data: response.data.map((event: any) =>
      filterEventData(event, resolveData)
    ),
  };
}

export async function createWorkflowRunEvent(
  id: string,
  data: CreateEventRequest,
  params?: CreateEventParams,
  config?: APIConfig
): Promise<EventResult> {
  const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;

  const result = await makeRequest({
    endpoint: `/v1/runs/${id}/events`,
    options: {
      method: 'POST',
      body: JSON.stringify(data, dateToStringReplacer),
    },
    config,
    schema: EventResultSchema,
  });

  return {
    ...result,
    event: filterEventData(result.event, resolveData),
  };
}

export async function createWorkflowRunEventBatch(
  id: string,
  data: CreateEventRequest[],
  params?: CreateEventParams,
  config?: APIConfig
): Promise<EventResult[]> {
  if (data.length === 0) {
    return [];
  }

  const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;

  // TODO: Use a dedicated batch endpoint when available on the server
  // For now, create events in parallel for improved performance
  const results = await Promise.all(
    data.map((eventData) =>
      makeRequest({
        endpoint: `/v1/runs/${id}/events`,
        options: {
          method: 'POST',
          body: JSON.stringify(eventData, dateToStringReplacer),
        },
        config,
        schema: EventResultSchema,
      })
    )
  );

  return results.map((result: any) => ({
    ...result,
    event: filterEventData(result.event, resolveData),
  }));
}
