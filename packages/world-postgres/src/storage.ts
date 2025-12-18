import { WorkflowAPIError } from '@workflow/errors';
import type {
  Event,
  EventResult,
  Hook,
  ListEventsParams,
  ListHooksParams,
  PaginatedResponse,
  ResolveData,
  Step,
  Storage,
  WorkflowRun,
} from '@workflow/world';
import {
  EventSchema,
  HookSchema,
  StepSchema,
  WorkflowRunSchema,
} from '@workflow/world';
import { and, desc, eq, gt, lt, sql } from 'drizzle-orm';
import { monotonicFactory } from 'ulid';
import { type Drizzle, Schema } from './drizzle/index.js';
import type { SerializedContent } from './drizzle/schema.js';
import { compact } from './util.js';

/**
 * Deserialize error JSON string (or legacy flat fields) into a StructuredError object
 * Handles backwards compatibility:
 * - If error is a JSON string with {message, stack, code} → parse into StructuredError
 * - If error is a plain string → treat as error message
 * - If errorStack/errorCode exist (legacy) → combine into StructuredError
 */
function deserializeRunError(run: any): WorkflowRun {
  const { error, errorStack, errorCode, ...rest } = run;

  if (!error && !errorStack && !errorCode) {
    return run as WorkflowRun;
  }

  // Try to parse as structured error JSON
  if (error) {
    try {
      const parsed = JSON.parse(error);
      if (typeof parsed === 'object' && parsed.message !== undefined) {
        return {
          ...rest,
          error: {
            message: parsed.message,
            stack: parsed.stack,
            code: parsed.code,
          },
        } as WorkflowRun;
      }
    } catch {
      // Not JSON, treat as plain string
    }
  }

  // Backwards compatibility: handle legacy separate fields or plain string error
  return {
    ...rest,
    error: {
      message: error || '',
      stack: errorStack,
      code: errorCode,
    },
  } as WorkflowRun;
}

/**
 * Deserialize error JSON string (or legacy flat fields) into a StructuredError object for steps
 */
function deserializeStepError(step: any): Step {
  const { error, ...rest } = step;

  if (!error) {
    return step as Step;
  }

  // Try to parse as structured error JSON
  if (error) {
    try {
      const parsed = JSON.parse(error);
      if (typeof parsed === 'object' && parsed.message !== undefined) {
        return {
          ...rest,
          error: {
            message: parsed.message,
            stack: parsed.stack,
            code: parsed.code,
          },
        } as Step;
      }
    } catch {
      // Not JSON, treat as plain string
    }
  }

  // Backwards compatibility: handle legacy separate fields or plain string error
  return {
    ...rest,
    error: {
      message: error || '',
    },
  } as Step;
}

export function createRunsStorage(drizzle: Drizzle): Storage['runs'] {
  const { runs } = Schema;
  const get = drizzle
    .select()
    .from(runs)
    .where(eq(runs.runId, sql.placeholder('id')))
    .limit(1)
    .prepare('workflow_runs_get');

  return {
    async get(id, params) {
      const [value] = await get.execute({ id });
      if (!value) {
        throw new WorkflowAPIError(`Run not found: ${id}`, { status: 404 });
      }
      value.output ||= value.outputJson;
      value.input ||= value.inputJson;
      value.executionContext ||= value.executionContextJson;
      const deserialized = deserializeRunError(compact(value));
      const parsed = WorkflowRunSchema.parse(deserialized);
      const resolveData = params?.resolveData ?? 'all';
      return filterRunData(parsed, resolveData);
    },
    async list(params) {
      const limit = params?.pagination?.limit ?? 20;
      const fromCursor = params?.pagination?.cursor;

      const all = await drizzle
        .select()
        .from(runs)
        .where(
          and(
            map(fromCursor, (c) => lt(runs.runId, c)),
            map(params?.workflowName, (wf) => eq(runs.workflowName, wf)),
            map(params?.status, (wf) => eq(runs.status, wf))
          )
        )
        .orderBy(desc(runs.runId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? 'all';
      return {
        data: values.map((v) => {
          const deserialized = deserializeRunError(compact(v));
          const parsed = WorkflowRunSchema.parse(deserialized);
          return filterRunData(parsed, resolveData);
        }),
        hasMore,
        cursor: values.at(-1)?.runId ?? null,
      };
    },
  };
}

function map<T, R>(obj: T | null | undefined, fn: (v: T) => R): undefined | R {
  return obj ? fn(obj) : undefined;
}

export function createEventsStorage(drizzle: Drizzle): Storage['events'] {
  const ulid = monotonicFactory();
  const { events } = Schema;

  return {
    async create(runId, data, params): Promise<EventResult> {
      const eventId = `wevt_${ulid()}`;

      // For run_created events, generate runId server-side if not provided
      let effectiveRunId = runId;
      if (data.eventType === 'run_created' && (!runId || runId === '')) {
        effectiveRunId = `wrun_${ulid()}`;
      }

      // Track entity created/updated for EventResult
      let run: WorkflowRun | undefined;
      let step: Step | undefined;
      let hook: Hook | undefined;
      const now = new Date();

      // Handle run_created event: create the run entity atomically
      if (data.eventType === 'run_created') {
        const eventData = (data as any).eventData as {
          deploymentId: string;
          workflowName: string;
          input: any[];
          executionContext?: Record<string, any>;
        };
        const [runValue] = await drizzle
          .insert(Schema.runs)
          .values({
            runId: effectiveRunId,
            deploymentId: eventData.deploymentId,
            workflowName: eventData.workflowName,
            input: eventData.input as SerializedContent,
            executionContext: eventData.executionContext as
              | SerializedContent
              | undefined,
            status: 'pending',
          })
          .onConflictDoNothing()
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        }
      }

      // Handle run_started event: update run status
      if (data.eventType === 'run_started') {
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: 'running',
            startedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId))
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        }
      }

      // Handle run_completed event: update run status
      if (data.eventType === 'run_completed') {
        const eventData = (data as any).eventData as { output?: any };
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: 'completed',
            output: eventData.output as SerializedContent | undefined,
            completedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId))
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        }
      }

      // Handle run_failed event: update run status
      if (data.eventType === 'run_failed') {
        const eventData = (data as any).eventData as {
          error: any;
          errorCode?: string;
        };
        const errorMessage =
          typeof eventData.error === 'string'
            ? eventData.error
            : (eventData.error?.message ?? 'Unknown error');
        // Store structured error as JSON for deserializeRunError to parse
        const errorJson = JSON.stringify({
          message: errorMessage,
          stack: eventData.error?.stack,
          code: eventData.errorCode,
        });
        const [runValue] = await drizzle
          .update(Schema.runs)
          .set({
            status: 'failed',
            error: errorJson,
            completedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId))
          .returning();
        if (runValue) {
          run = deserializeRunError(compact(runValue));
        }
      }

      // Handle step_created event: create step entity
      if (data.eventType === 'step_created') {
        const eventData = (data as any).eventData as {
          stepName: string;
          input: any;
        };
        const [stepValue] = await drizzle
          .insert(Schema.steps)
          .values({
            runId: effectiveRunId,
            stepId: data.correlationId!,
            stepName: eventData.stepName,
            input: eventData.input as SerializedContent,
            status: 'pending',
            attempt: 0,
          })
          .onConflictDoNothing()
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        }
      }

      // Handle step_started event: update step status
      if (data.eventType === 'step_started') {
        const eventData = (data as any).eventData as { attempt?: number };
        const attempt = eventData?.attempt ?? 1;
        // Only set startedAt on first attempt - preserve original start time on retries
        const updateData: {
          status: 'running';
          attempt: number;
          startedAt?: Date;
        } = {
          status: 'running',
          attempt,
        };
        if (attempt === 1) {
          updateData.startedAt = now;
        }
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set(updateData)
          .where(
            and(
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!)
            )
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        }
      }

      // Handle step_completed event: update step status
      if (data.eventType === 'step_completed') {
        const eventData = (data as any).eventData as { result?: any };
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set({
            status: 'completed',
            output: eventData.result as SerializedContent | undefined,
            completedAt: now,
          })
          .where(
            and(
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!)
            )
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        }
      }

      // Handle step_failed event: update step status
      if (data.eventType === 'step_failed') {
        const eventData = (data as any).eventData as {
          error?: string;
          stack?: string;
          fatal?: boolean;
        };
        const updateData: Partial<typeof Schema.steps._.inferInsert> = {};
        if (eventData.fatal) {
          updateData.status = 'failed';
          // Store structured error as JSON for deserializeStepError to parse
          updateData.error = JSON.stringify({
            message: eventData.error,
            stack: eventData.stack,
          });
          updateData.completedAt = now;
        }
        // For non-fatal failures, we just log the event but don't change status
        if (Object.keys(updateData).length > 0) {
          const [stepValue] = await drizzle
            .update(Schema.steps)
            .set(updateData)
            .where(
              and(
                eq(Schema.steps.runId, effectiveRunId),
                eq(Schema.steps.stepId, data.correlationId!)
              )
            )
            .returning();
          if (stepValue) {
            step = deserializeStepError(compact(stepValue));
          }
        }
      }

      // Handle step_retrying event: update step to pending for retry
      if (data.eventType === 'step_retrying') {
        const eventData = (data as any).eventData as {
          attempt?: number;
          retryAfter?: Date;
        };
        const [stepValue] = await drizzle
          .update(Schema.steps)
          .set({
            status: 'pending',
            retryAfter: eventData.retryAfter,
          })
          .where(
            and(
              eq(Schema.steps.runId, effectiveRunId),
              eq(Schema.steps.stepId, data.correlationId!)
            )
          )
          .returning();
        if (stepValue) {
          step = deserializeStepError(compact(stepValue));
        }
      }

      // Handle hook_created event: create hook entity
      if (data.eventType === 'hook_created') {
        const eventData = (data as any).eventData as {
          token: string;
          metadata?: any;
        };
        const [hookValue] = await drizzle
          .insert(Schema.hooks)
          .values({
            runId: effectiveRunId,
            hookId: data.correlationId!,
            token: eventData.token,
            metadata: eventData.metadata as SerializedContent,
            ownerId: '', // TODO: get from context
            projectId: '', // TODO: get from context
            environment: '', // TODO: get from context
          })
          .onConflictDoNothing()
          .returning();
        if (hookValue) {
          hookValue.metadata ||= hookValue.metadataJson;
          hook = HookSchema.parse(compact(hookValue));
        }
      }

      const [value] = await drizzle
        .insert(events)
        .values({
          runId: effectiveRunId,
          eventId,
          correlationId: data.correlationId,
          eventType: data.eventType,
          eventData: 'eventData' in data ? data.eventData : undefined,
        })
        .returning({ createdAt: events.createdAt });
      if (!value) {
        throw new WorkflowAPIError(`Event ${eventId} could not be created`, {
          status: 409,
        });
      }
      const result = { ...data, ...value, runId: effectiveRunId, eventId };
      const parsed = EventSchema.parse(result);
      const resolveData = params?.resolveData ?? 'all';
      return { event: filterEventData(parsed, resolveData), run, step, hook };
    },
    async createBatch(runId, data, params): Promise<EventResult[]> {
      if (data.length === 0) {
        return [];
      }

      const resolveData = params?.resolveData ?? 'all';
      const now = new Date();

      // For run_created events, generate runId server-side if not provided
      const hasRunCreated = data.some((e) => e.eventType === 'run_created');
      let effectiveRunId = runId;
      if (hasRunCreated && (!runId || runId === '')) {
        effectiveRunId = `wrun_${ulid()}`;
      }

      // Separate events by type for entity creation
      const runCreatedEvents = data.filter(
        (e) => e.eventType === 'run_created'
      );
      const runStartedEvents = data.filter(
        (e) => e.eventType === 'run_started'
      );
      const runCompletedEvents = data.filter(
        (e) => e.eventType === 'run_completed'
      );
      const runFailedEvents = data.filter((e) => e.eventType === 'run_failed');
      const runCancelledEvents = data.filter(
        (e) => e.eventType === 'run_cancelled'
      );
      const runPausedEvents = data.filter((e) => e.eventType === 'run_paused');
      const runResumedEvents = data.filter(
        (e) => e.eventType === 'run_resumed'
      );
      const stepCreatedEvents = data.filter(
        (e) => e.eventType === 'step_created'
      );
      const hookCreatedEvents = data.filter(
        (e) => e.eventType === 'hook_created'
      );

      // Create run entities atomically with events
      if (runCreatedEvents.length > 0) {
        const runsToInsert = runCreatedEvents.map((eventData) => {
          const runData = (eventData as any).eventData as {
            deploymentId: string;
            workflowName: string;
            input: any[];
            executionContext?: Record<string, any>;
          };
          return {
            runId: effectiveRunId,
            deploymentId: runData.deploymentId,
            workflowName: runData.workflowName,
            input: runData.input as SerializedContent,
            executionContext: runData.executionContext as
              | SerializedContent
              | undefined,
            status: 'pending' as const,
          };
        });
        await drizzle
          .insert(Schema.runs)
          .values(runsToInsert)
          .onConflictDoNothing();
      }

      // Update run status for run_started events
      if (runStartedEvents.length > 0) {
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'running',
            startedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Update run status for run_completed events
      if (runCompletedEvents.length > 0) {
        const completedData = (runCompletedEvents[0] as any).eventData as {
          output?: any;
        };
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'completed',
            output: completedData.output as SerializedContent | undefined,
            completedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Update run status for run_failed events
      if (runFailedEvents.length > 0) {
        const failedData = (runFailedEvents[0] as any).eventData as {
          error: any;
          errorCode?: string;
        };
        const errorMessage =
          typeof failedData.error === 'string'
            ? failedData.error
            : (failedData.error?.message ?? 'Unknown error');
        // Store structured error as JSON for deserializeRunError to parse
        const errorJson = JSON.stringify({
          message: errorMessage,
          stack: failedData.error?.stack,
          code: failedData.errorCode,
        });
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'failed',
            error: errorJson,
            completedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Update run status for run_cancelled events
      if (runCancelledEvents.length > 0) {
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'cancelled',
            completedAt: now,
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Update run status for run_paused events
      if (runPausedEvents.length > 0) {
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'paused',
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Update run status for run_resumed events
      if (runResumedEvents.length > 0) {
        await drizzle
          .update(Schema.runs)
          .set({
            status: 'running',
            updatedAt: now,
          })
          .where(eq(Schema.runs.runId, effectiveRunId));
      }

      // Create step entities atomically with events
      if (stepCreatedEvents.length > 0) {
        const stepsToInsert = stepCreatedEvents.map((eventData) => {
          const stepData = (eventData as any).eventData as {
            stepName: string;
            input: any;
          };
          return {
            runId: effectiveRunId,
            stepId: eventData.correlationId!,
            stepName: stepData.stepName,
            input: stepData.input as SerializedContent,
            status: 'pending' as const,
            attempt: 0,
          };
        });
        await drizzle
          .insert(Schema.steps)
          .values(stepsToInsert)
          .onConflictDoNothing();
      }

      // Create hook entities atomically with events
      if (hookCreatedEvents.length > 0) {
        const hooksToInsert = hookCreatedEvents.map((eventData) => {
          const hookData = (eventData as any).eventData as {
            token: string;
            metadata?: any;
          };
          return {
            runId: effectiveRunId,
            hookId: eventData.correlationId!,
            token: hookData.token,
            metadata: hookData.metadata as SerializedContent,
            ownerId: '', // TODO: get from context
            projectId: '', // TODO: get from context
            environment: '', // TODO: get from context
          };
        });
        await drizzle
          .insert(Schema.hooks)
          .values(hooksToInsert)
          .onConflictDoNothing();
      }

      // Insert all events in a single batch query
      const eventsToInsert = data.map((eventData) => ({
        runId: effectiveRunId,
        eventId: `wevt_${ulid()}`,
        correlationId: eventData.correlationId,
        eventType: eventData.eventType,
        eventData: 'eventData' in eventData ? eventData.eventData : undefined,
      }));

      const values = await drizzle
        .insert(events)
        .values(eventsToInsert)
        .returning({ eventId: events.eventId, createdAt: events.createdAt });

      // Combine input data with returned values
      // TODO: Return actual entity data from the database after entity creation is moved here
      return data.map((eventData, i) => {
        const result = { ...eventData, ...values[i], runId: effectiveRunId };
        const parsed = EventSchema.parse(result);
        return { event: filterEventData(parsed, resolveData) };
      });
    },
    async list(params: ListEventsParams): Promise<PaginatedResponse<Event>> {
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder || 'asc';
      const order =
        sortOrder === 'desc'
          ? { by: desc(events.eventId), compare: lt }
          : { by: events.eventId, compare: gt };
      const all = await drizzle
        .select()
        .from(events)
        .where(
          and(
            eq(events.runId, params.runId),
            map(params.pagination?.cursor, (c) =>
              order.compare(events.eventId, c)
            )
          )
        )
        .orderBy(order.by)
        .limit(limit + 1);

      const values = all.slice(0, limit);

      const resolveData = params?.resolveData ?? 'all';
      return {
        data: values.map((v) => {
          v.eventData ||= v.eventDataJson;
          const parsed = EventSchema.parse(compact(v));
          return filterEventData(parsed, resolveData);
        }),
        cursor: values.at(-1)?.eventId ?? null,
        hasMore: all.length > limit,
      };
    },
    async listByCorrelationId(params) {
      const limit = params?.pagination?.limit ?? 100;
      const sortOrder = params.pagination?.sortOrder || 'asc';
      const order =
        sortOrder === 'desc'
          ? { by: desc(events.eventId), compare: lt }
          : { by: events.eventId, compare: gt };
      const all = await drizzle
        .select()
        .from(events)
        .where(
          and(
            eq(events.correlationId, params.correlationId),
            map(params.pagination?.cursor, (c) =>
              order.compare(events.eventId, c)
            )
          )
        )
        .orderBy(order.by)
        .limit(limit + 1);

      const values = all.slice(0, limit);

      const resolveData = params?.resolveData ?? 'all';
      return {
        data: values.map((v) => {
          v.eventData ||= v.eventDataJson;
          const parsed = EventSchema.parse(compact(v));
          return filterEventData(parsed, resolveData);
        }),
        cursor: values.at(-1)?.eventId ?? null,
        hasMore: all.length > limit,
      };
    },
  };
}

export function createHooksStorage(drizzle: Drizzle): Storage['hooks'] {
  const { hooks } = Schema;
  const getByToken = drizzle
    .select()
    .from(hooks)
    .where(eq(hooks.token, sql.placeholder('token')))
    .limit(1)
    .prepare('workflow_hooks_get_by_token');

  return {
    async get(hookId, params) {
      const [value] = await drizzle
        .select()
        .from(hooks)
        .where(eq(hooks.hookId, hookId))
        .limit(1);
      value.metadata ||= value.metadataJson;
      const parsed = HookSchema.parse(compact(value));
      const resolveData = params?.resolveData ?? 'all';
      return filterHookData(parsed, resolveData);
    },
    async getByToken(token, params) {
      const [value] = await getByToken.execute({ token });
      if (!value) {
        throw new WorkflowAPIError(`Hook not found for token: ${token}`, {
          status: 404,
        });
      }
      value.metadata ||= value.metadataJson;
      const parsed = HookSchema.parse(compact(value));
      const resolveData = params?.resolveData ?? 'all';
      return filterHookData(parsed, resolveData);
    },
    async list(params: ListHooksParams) {
      const limit = params?.pagination?.limit ?? 100;
      const fromCursor = params?.pagination?.cursor;
      const all = await drizzle
        .select()
        .from(hooks)
        .where(
          and(
            map(params.runId, (id) => eq(hooks.runId, id)),
            map(fromCursor, (c) => lt(hooks.hookId, c))
          )
        )
        .orderBy(desc(hooks.hookId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? 'all';
      return {
        data: values.map((v) => {
          v.metadata ||= v.metadataJson;
          const parsed = HookSchema.parse(compact(v));
          return filterHookData(parsed, resolveData);
        }),
        cursor: values.at(-1)?.hookId ?? null,
        hasMore,
      };
    },
  };
}

export function createStepsStorage(drizzle: Drizzle): Storage['steps'] {
  const { steps } = Schema;

  return {
    async get(runId, stepId, params) {
      // If runId is not provided, query only by stepId
      const whereClause = runId
        ? and(eq(steps.stepId, stepId), eq(steps.runId, runId))
        : eq(steps.stepId, stepId);

      const [value] = await drizzle
        .select()
        .from(steps)
        .where(whereClause)
        .limit(1);

      if (!value) {
        throw new WorkflowAPIError(`Step not found: ${stepId}`, {
          status: 404,
        });
      }
      value.output ||= value.outputJson;
      const deserialized = deserializeStepError(compact(value));
      const parsed = StepSchema.parse(deserialized);
      const resolveData = params?.resolveData ?? 'all';
      return filterStepData(parsed, resolveData);
    },
    async list(params) {
      const limit = params?.pagination?.limit ?? 20;
      const fromCursor = params?.pagination?.cursor;

      const all = await drizzle
        .select()
        .from(steps)
        .where(
          and(
            eq(steps.runId, params.runId),
            map(fromCursor, (c) => lt(steps.stepId, c))
          )
        )
        .orderBy(desc(steps.stepId))
        .limit(limit + 1);
      const values = all.slice(0, limit);
      const hasMore = all.length > limit;

      const resolveData = params?.resolveData ?? 'all';
      return {
        data: values.map((v) => {
          const deserialized = deserializeStepError(compact(v));
          const parsed = StepSchema.parse(deserialized);
          return filterStepData(parsed, resolveData);
        }),
        hasMore,
        cursor: values.at(-1)?.stepId ?? null,
      };
    },
  };
}

function filterStepData(step: Step, resolveData: ResolveData): Step {
  if (resolveData === 'none') {
    const { input: _, output: __, ...rest } = step;

    return { input: [], output: undefined, ...rest };
  }
  return step;
}

function filterRunData(
  run: WorkflowRun,
  resolveData: ResolveData
): WorkflowRun {
  if (resolveData === 'none') {
    const { input: _, output: __, ...rest } = run;

    return { input: [], output: undefined, ...rest };
  }
  return run;
}

function filterHookData(hook: Hook, resolveData: ResolveData): Hook {
  if (resolveData === 'none' && 'metadata' in hook) {
    const { metadata: _, ...rest } = hook;

    return { metadata: undefined, ...rest };
  }
  return hook;
}

function filterEventData(event: Event, resolveData: ResolveData): Event {
  if (resolveData === 'none' && 'eventData' in event) {
    const { eventData: _, ...rest } = event;

    return rest as Event;
  }
  return event;
}
