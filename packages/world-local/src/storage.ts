import path from 'node:path';
import { WorkflowRunNotFoundError } from '@workflow/errors';
import {
  type Event,
  type EventResult,
  EventSchema,
  type GetHookParams,
  type Hook,
  HookSchema,
  type ListHooksParams,
  type PaginatedResponse,
  type Step,
  StepSchema,
  type Storage,
  type WorkflowRun,
  WorkflowRunSchema,
} from '@workflow/world';
import { monotonicFactory } from 'ulid';
import { DEFAULT_RESOLVE_DATA_OPTION } from './config.js';
import {
  deleteJSON,
  listJSONFiles,
  paginatedFileSystemQuery,
  readJSON,
  ulidToDate,
  writeJSON,
} from './fs.js';

// Create a monotonic ULID factory that ensures ULIDs are always increasing
// even when generated within the same millisecond
const monotonicUlid = monotonicFactory(() => Math.random());

// Helper functions to filter data based on resolveData setting
function filterRunData(
  run: WorkflowRun,
  resolveData: 'none' | 'all'
): WorkflowRun {
  if (resolveData === 'none') {
    return {
      ...run,
      input: [],
      output: undefined,
    };
  }
  return run;
}

function filterStepData(step: Step, resolveData: 'none' | 'all'): Step {
  if (resolveData === 'none') {
    return {
      ...step,
      input: [],
      output: undefined,
    };
  }
  return step;
}

function filterEventData(event: Event, resolveData: 'none' | 'all'): Event {
  if (resolveData === 'none') {
    const { eventData: _eventData, ...rest } = event as any;
    return rest;
  }
  return event;
}

function filterHookData(hook: Hook, resolveData: 'none' | 'all'): Hook {
  if (resolveData === 'none') {
    const { metadata: _metadata, ...rest } = hook as any;
    return rest;
  }
  return hook;
}

const getObjectCreatedAt =
  (idPrefix: string) =>
  (filename: string): Date | null => {
    const replaceRegex = new RegExp(`^${idPrefix}_`, 'g');
    const dashIndex = filename.indexOf('-');

    if (dashIndex === -1) {
      // No dash - extract ULID from the filename (e.g., wrun_ULID.json, evnt_ULID.json)
      const ulid = filename.replace(/\.json$/, '').replace(replaceRegex, '');
      return ulidToDate(ulid);
    }

    // For composite keys like {runId}-{stepId}, extract from the appropriate part
    if (idPrefix === 'step') {
      // Steps use sequential IDs (step_0, step_1, etc.) - no timestamp in filename.
      // Return null to skip filename-based optimization and defer to JSON-based filtering.
      return null;
    }

    // For events: wrun_ULID-evnt_ULID.json - extract from the eventId part
    const id = filename.substring(dashIndex + 1).replace(/\.json$/, '');
    const ulid = id.replace(replaceRegex, '');
    return ulidToDate(ulid);
  };

/**
 * Creates a hooks storage implementation using the filesystem.
 * Implements the Storage['hooks'] interface with hook CRUD operations.
 */
function createHooksStorage(basedir: string): Storage['hooks'] {
  // Helper function to find a hook by token (shared between getByToken)
  async function findHookByToken(token: string): Promise<Hook | null> {
    const hooksDir = path.join(basedir, 'hooks');
    const files = await listJSONFiles(hooksDir);

    for (const file of files) {
      const hookPath = path.join(hooksDir, `${file}.json`);
      const hook = await readJSON(hookPath, HookSchema);
      if (hook && hook.token === token) {
        return hook;
      }
    }

    return null;
  }

  async function get(hookId: string, params?: GetHookParams): Promise<Hook> {
    const hookPath = path.join(basedir, 'hooks', `${hookId}.json`);
    const hook = await readJSON(hookPath, HookSchema);
    if (!hook) {
      throw new Error(`Hook ${hookId} not found`);
    }
    const resolveData = params?.resolveData || DEFAULT_RESOLVE_DATA_OPTION;
    return filterHookData(hook, resolveData);
  }

  async function getByToken(token: string): Promise<Hook> {
    const hook = await findHookByToken(token);
    if (!hook) {
      throw new Error(`Hook with token ${token} not found`);
    }
    return hook;
  }

  async function list(
    params: ListHooksParams
  ): Promise<PaginatedResponse<Hook>> {
    const hooksDir = path.join(basedir, 'hooks');
    const resolveData = params.resolveData || DEFAULT_RESOLVE_DATA_OPTION;

    const result = await paginatedFileSystemQuery({
      directory: hooksDir,
      schema: HookSchema,
      sortOrder: params.pagination?.sortOrder,
      limit: params.pagination?.limit,
      cursor: params.pagination?.cursor,
      filePrefix: undefined, // Hooks don't have ULIDs, so we can't optimize by filename
      filter: (hook) => {
        // Filter by runId if provided
        if (params.runId && hook.runId !== params.runId) {
          return false;
        }
        return true;
      },
      getCreatedAt: () => {
        // Hook files don't have ULID timestamps in filename
        // We need to read the file to get createdAt, but that's inefficient
        // So we return the hook's createdAt directly (item.createdAt will be used for sorting)
        // Return a dummy date to pass the null check, actual sorting uses item.createdAt
        return new Date(0);
      },
      getId: (hook) => hook.hookId,
    });

    // Transform the data after pagination
    return {
      ...result,
      data: result.data.map((hook) => filterHookData(hook, resolveData)),
    };
  }

  return { get, getByToken, list };
}

/**
 * Helper function to delete all hooks associated with a workflow run
 */
async function deleteAllHooksForRun(
  basedir: string,
  runId: string
): Promise<void> {
  const hooksDir = path.join(basedir, 'hooks');
  const files = await listJSONFiles(hooksDir);

  for (const file of files) {
    const hookPath = path.join(hooksDir, `${file}.json`);
    const hook = await readJSON(hookPath, HookSchema);
    if (hook && hook.runId === runId) {
      await deleteJSON(hookPath);
    }
  }
}

export function createStorage(basedir: string): Storage {
  return {
    runs: {
      async get(id, params) {
        const runPath = path.join(basedir, 'runs', `${id}.json`);
        const run = await readJSON(runPath, WorkflowRunSchema);
        if (!run) {
          throw new WorkflowRunNotFoundError(id);
        }
        const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        return filterRunData(run, resolveData);
      },

      async list(params) {
        const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        const result = await paginatedFileSystemQuery({
          directory: path.join(basedir, 'runs'),
          schema: WorkflowRunSchema,
          filter: (run) => {
            if (
              params?.workflowName &&
              run.workflowName !== params.workflowName
            ) {
              return false;
            }
            if (params?.status && run.status !== params.status) {
              return false;
            }
            return true;
          },
          sortOrder: params?.pagination?.sortOrder ?? 'desc',
          limit: params?.pagination?.limit,
          cursor: params?.pagination?.cursor,
          getCreatedAt: getObjectCreatedAt('wrun'),
          getId: (run) => run.runId,
        });

        // If resolveData is "none", replace input/output with empty data
        if (resolveData === 'none') {
          return {
            ...result,
            data: result.data.map((run) => ({
              ...run,
              input: [],
              output: undefined,
            })),
          };
        }

        return result;
      },
    },

    steps: {
      async get(
        runId: string | undefined,
        stepId: string,
        params
      ): Promise<Step> {
        if (!runId) {
          const fileIds = await listJSONFiles(path.join(basedir, 'steps'));
          const fileId = fileIds.find((fileId) =>
            fileId.endsWith(`-${stepId}`)
          );
          if (!fileId) {
            throw new Error(`Step ${stepId} not found`);
          }
          runId = fileId.split('-')[0];
        }
        const compositeKey = `${runId}-${stepId}`;
        const stepPath = path.join(basedir, 'steps', `${compositeKey}.json`);
        const step = await readJSON(stepPath, StepSchema);
        if (!step) {
          throw new Error(`Step ${stepId} in run ${runId} not found`);
        }
        const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        return filterStepData(step, resolveData);
      },

      async list(params) {
        const resolveData = params.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        const result = await paginatedFileSystemQuery({
          directory: path.join(basedir, 'steps'),
          schema: StepSchema,
          filePrefix: `${params.runId}-`,
          sortOrder: params.pagination?.sortOrder ?? 'desc',
          limit: params.pagination?.limit,
          cursor: params.pagination?.cursor,
          getCreatedAt: getObjectCreatedAt('step'),
          getId: (step) => step.stepId,
        });

        // If resolveData is "none", replace input/output with empty data
        if (resolveData === 'none') {
          return {
            ...result,
            data: result.data.map((step) => ({
              ...step,
              input: [],
              output: undefined,
            })),
          };
        }

        return result;
      },
    },

    // Events - filesystem-backed storage
    events: {
      async create(runId, data, params): Promise<EventResult> {
        const eventId = `evnt_${monotonicUlid()}`;
        const now = new Date();

        // For run_created events, generate runId server-side
        let effectiveRunId = runId;
        if (data.eventType === 'run_created' && (!runId || runId === '')) {
          effectiveRunId = `wrun_${monotonicUlid()}`;
        }

        const event: Event = {
          ...data,
          runId: effectiveRunId,
          eventId,
          createdAt: now,
        };

        // Track entity created/updated for EventResult
        let run: WorkflowRun | undefined;
        let step: Step | undefined;
        let hook: Hook | undefined;

        // Create/update entity based on event type (event-sourced architecture)
        // Run lifecycle events
        if (data.eventType === 'run_created' && 'eventData' in data) {
          const runData = data.eventData as {
            deploymentId: string;
            workflowName: string;
            input: any[];
            executionContext?: Record<string, any>;
          };
          run = {
            runId: effectiveRunId,
            deploymentId: runData.deploymentId,
            status: 'pending',
            workflowName: runData.workflowName,
            executionContext: runData.executionContext,
            input: runData.input || [],
            output: undefined,
            error: undefined,
            startedAt: undefined,
            completedAt: undefined,
            createdAt: now,
            updatedAt: now,
          };
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          await writeJSON(runPath, run);
        } else if (data.eventType === 'run_started') {
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              status: 'running',
              output: undefined,
              error: undefined,
              completedAt: undefined,
              startedAt: existingRun.startedAt ?? now,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
          }
        } else if (data.eventType === 'run_completed' && 'eventData' in data) {
          const completedData = data.eventData as { output?: any };
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              startedAt: existingRun.startedAt,
              status: 'completed',
              output: completedData.output,
              error: undefined,
              completedAt: now,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
            await deleteAllHooksForRun(basedir, effectiveRunId);
          }
        } else if (data.eventType === 'run_failed' && 'eventData' in data) {
          const failedData = data.eventData as {
            error: any;
            errorCode?: string;
          };
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              startedAt: existingRun.startedAt,
              status: 'failed',
              output: undefined,
              error: {
                message:
                  typeof failedData.error === 'string'
                    ? failedData.error
                    : (failedData.error?.message ?? 'Unknown error'),
                stack: failedData.error?.stack,
                code: failedData.errorCode,
              },
              completedAt: now,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
            await deleteAllHooksForRun(basedir, effectiveRunId);
          }
        } else if (data.eventType === 'run_cancelled') {
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              startedAt: existingRun.startedAt,
              status: 'cancelled',
              output: undefined,
              error: undefined,
              completedAt: now,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
            await deleteAllHooksForRun(basedir, effectiveRunId);
          }
        } else if (data.eventType === 'run_paused') {
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              startedAt: existingRun.startedAt,
              status: 'paused',
              output: undefined,
              error: undefined,
              completedAt: undefined,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
          }
        } else if (data.eventType === 'run_resumed') {
          const runPath = path.join(basedir, 'runs', `${effectiveRunId}.json`);
          const existingRun = await readJSON(runPath, WorkflowRunSchema);
          if (existingRun) {
            run = {
              runId: existingRun.runId,
              deploymentId: existingRun.deploymentId,
              workflowName: existingRun.workflowName,
              executionContext: existingRun.executionContext,
              input: existingRun.input,
              createdAt: existingRun.createdAt,
              expiredAt: existingRun.expiredAt,
              startedAt: existingRun.startedAt,
              status: 'running',
              output: undefined,
              error: undefined,
              completedAt: undefined,
              updatedAt: now,
            };
            await writeJSON(runPath, run, { overwrite: true });
          }
        } else if (
          // Step lifecycle events
          data.eventType === 'step_created' &&
          'eventData' in data
        ) {
          const stepData = data.eventData as {
            stepName: string;
            input: any;
          };
          step = {
            runId: effectiveRunId,
            stepId: data.correlationId,
            stepName: stepData.stepName,
            status: 'pending',
            input: stepData.input,
            output: undefined,
            error: undefined,
            attempt: 0,
            startedAt: undefined,
            completedAt: undefined,
            createdAt: now,
            updatedAt: now,
          };
          const stepCompositeKey = `${effectiveRunId}-${data.correlationId}`;
          const stepPath = path.join(
            basedir,
            'steps',
            `${stepCompositeKey}.json`
          );
          await writeJSON(stepPath, step);
        } else if (data.eventType === 'step_started') {
          const stepCompositeKey = `${effectiveRunId}-${data.correlationId}`;
          const stepPath = path.join(
            basedir,
            'steps',
            `${stepCompositeKey}.json`
          );
          const existingStep = await readJSON(stepPath, StepSchema);
          if (existingStep) {
            const startedData =
              'eventData' in data
                ? (data.eventData as { attempt?: number })
                : {};
            step = {
              ...existingStep,
              status: 'running',
              startedAt: existingStep.startedAt ?? now,
              attempt: startedData.attempt ?? existingStep.attempt,
              updatedAt: now,
            };
            await writeJSON(stepPath, step, { overwrite: true });
          }
        } else if (data.eventType === 'step_completed' && 'eventData' in data) {
          const completedData = data.eventData as { result: any };
          const stepCompositeKey = `${effectiveRunId}-${data.correlationId}`;
          const stepPath = path.join(
            basedir,
            'steps',
            `${stepCompositeKey}.json`
          );
          const existingStep = await readJSON(stepPath, StepSchema);
          if (existingStep) {
            step = {
              ...existingStep,
              status: 'completed',
              output: completedData.result,
              completedAt: now,
              updatedAt: now,
            };
            await writeJSON(stepPath, step, { overwrite: true });
          }
        } else if (data.eventType === 'step_failed' && 'eventData' in data) {
          const failedData = data.eventData as {
            error: any;
            stack?: string;
            fatal?: boolean;
          };
          // Only update step entity to 'failed' if it's a fatal error
          // Non-fatal failures are just logged in the event log and the step will be retried
          if (failedData.fatal) {
            const stepCompositeKey = `${effectiveRunId}-${data.correlationId}`;
            const stepPath = path.join(
              basedir,
              'steps',
              `${stepCompositeKey}.json`
            );
            const existingStep = await readJSON(stepPath, StepSchema);
            if (existingStep) {
              step = {
                ...existingStep,
                status: 'failed',
                error: {
                  message:
                    typeof failedData.error === 'string'
                      ? failedData.error
                      : (failedData.error?.message ?? 'Unknown error'),
                  stack: failedData.stack,
                },
                completedAt: now,
                updatedAt: now,
              };
              await writeJSON(stepPath, step, { overwrite: true });
            }
          }
        } else if (data.eventType === 'step_retrying' && 'eventData' in data) {
          const retryData = data.eventData as {
            attempt: number;
            retryAfter?: Date;
          };
          const stepCompositeKey = `${effectiveRunId}-${data.correlationId}`;
          const stepPath = path.join(
            basedir,
            'steps',
            `${stepCompositeKey}.json`
          );
          const existingStep = await readJSON(stepPath, StepSchema);
          if (existingStep) {
            step = {
              ...existingStep,
              status: 'pending',
              attempt: retryData.attempt,
              retryAfter: retryData.retryAfter,
              updatedAt: now,
            };
            await writeJSON(stepPath, step, { overwrite: true });
          }
        } else if (
          // Hook lifecycle events
          data.eventType === 'hook_created' &&
          'eventData' in data
        ) {
          const hookData = data.eventData as {
            token: string;
            metadata?: any;
          };

          // Check for duplicate token before creating hook
          const hooksDir = path.join(basedir, 'hooks');
          const hookFiles = await listJSONFiles(hooksDir);
          for (const file of hookFiles) {
            const existingHookPath = path.join(hooksDir, `${file}.json`);
            const existingHook = await readJSON(existingHookPath, HookSchema);
            if (existingHook && existingHook.token === hookData.token) {
              throw new Error(
                `Hook with token ${hookData.token} already exists for this project`
              );
            }
          }

          hook = {
            runId: effectiveRunId,
            hookId: data.correlationId,
            token: hookData.token,
            metadata: hookData.metadata,
            ownerId: 'local-owner',
            projectId: 'local-project',
            environment: 'local',
            createdAt: now,
          };
          const hookPath = path.join(
            basedir,
            'hooks',
            `${data.correlationId}.json`
          );
          await writeJSON(hookPath, hook);
        } else if (data.eventType === 'hook_disposed') {
          // Delete the hook when disposed
          const hookPath = path.join(
            basedir,
            'hooks',
            `${data.correlationId}.json`
          );
          await deleteJSON(hookPath);
        }
        // Note: hook_received events are stored in the event log but don't
        // modify the Hook entity (which doesn't have a payload field)

        // Store event using composite key {runId}-{eventId}
        const compositeKey = `${effectiveRunId}-${eventId}`;
        const eventPath = path.join(basedir, 'events', `${compositeKey}.json`);
        await writeJSON(eventPath, event);

        const resolveData = params?.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        const filteredEvent = filterEventData(event, resolveData);

        // Return EventResult with event and any created/updated entity
        return {
          event: filteredEvent,
          run,
          step,
          hook,
        };
      },

      async createBatch(runId, data, params): Promise<EventResult[]> {
        // createBatch is just a sequential loop over create() to ensure monotonic ULIDs
        const results: EventResult[] = [];
        for (const eventData of data) {
          const result = await this.create(runId, eventData, params);
          results.push(result);
        }
        return results;
      },

      async list(params) {
        const { runId } = params;
        const resolveData = params.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        const result = await paginatedFileSystemQuery({
          directory: path.join(basedir, 'events'),
          schema: EventSchema,
          filePrefix: `${runId}-`,
          // Events in chronological order (oldest first) by default,
          // different from the default for other list calls.
          sortOrder: params.pagination?.sortOrder ?? 'asc',
          limit: params.pagination?.limit,
          cursor: params.pagination?.cursor,
          getCreatedAt: getObjectCreatedAt('evnt'),
          getId: (event) => event.eventId,
        });

        // If resolveData is "none", remove eventData from events
        if (resolveData === 'none') {
          return {
            ...result,
            data: result.data.map((event) => {
              const { eventData: _eventData, ...rest } = event as any;
              return rest;
            }),
          };
        }

        return result;
      },

      async listByCorrelationId(params) {
        const correlationId = params.correlationId;
        const resolveData = params.resolveData ?? DEFAULT_RESOLVE_DATA_OPTION;
        const result = await paginatedFileSystemQuery({
          directory: path.join(basedir, 'events'),
          schema: EventSchema,
          // No filePrefix - search all events
          filter: (event) => event.correlationId === correlationId,
          // Events in chronological order (oldest first) by default,
          // different from the default for other list calls.
          sortOrder: params.pagination?.sortOrder ?? 'asc',
          limit: params.pagination?.limit,
          cursor: params.pagination?.cursor,
          getCreatedAt: getObjectCreatedAt('evnt'),
          getId: (event) => event.eventId,
        });

        // If resolveData is "none", remove eventData from events
        if (resolveData === 'none') {
          return {
            ...result,
            data: result.data.map((event) => {
              const { eventData: _eventData, ...rest } = event as any;
              return rest;
            }),
          };
        }

        return result;
      },
    },

    // Hooks
    hooks: createHooksStorage(basedir),
  };
}
