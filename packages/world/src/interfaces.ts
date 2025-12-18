import type {
  CreateEventParams,
  CreateEventRequest,
  Event,
  EventResult,
  ListEventsByCorrelationIdParams,
  ListEventsParams,
} from './events.js';
import type { GetHookParams, Hook, ListHooksParams } from './hooks.js';
import type { Queue } from './queue.js';
import type {
  GetWorkflowRunParams,
  ListWorkflowRunsParams,
  WorkflowRun,
} from './runs.js';
import type { PaginatedResponse } from './shared.js';
import type {
  GetStepParams,
  ListWorkflowRunStepsParams,
  Step,
} from './steps.js';

export interface Streamer {
  writeToStream(
    name: string,
    runId: string | Promise<string>,
    chunk: string | Uint8Array
  ): Promise<void>;
  closeStream(name: string, runId: string | Promise<string>): Promise<void>;
  readFromStream(
    name: string,
    startIndex?: number
  ): Promise<ReadableStream<Uint8Array>>;
  listStreamsByRunId(runId: string): Promise<string[]>;
}

/**
 * Storage interface for workflow data.
 *
 * All entity mutations (runs, steps, hooks) MUST go through events.create() or events.createBatch().
 * The World implementation atomically creates the entity when processing the corresponding event.
 *
 * Entity methods are read-only:
 * - runs: get, list
 * - steps: get, list
 * - hooks: get, getByToken, list
 *
 * State changes (cancel, pause, resume, dispose) are done via events:
 * - run_cancelled, run_paused, run_resumed events for run state changes
 * - hook_disposed event for hook disposal
 */
export interface Storage {
  runs: {
    get(id: string, params?: GetWorkflowRunParams): Promise<WorkflowRun>;
    list(
      params?: ListWorkflowRunsParams
    ): Promise<PaginatedResponse<WorkflowRun>>;
  };

  steps: {
    get(
      runId: string | undefined,
      stepId: string,
      params?: GetStepParams
    ): Promise<Step>;
    list(params: ListWorkflowRunStepsParams): Promise<PaginatedResponse<Step>>;
  };

  events: {
    /**
     * Create an event and atomically update the corresponding entity.
     * Returns both the event and the affected entity (run/step/hook).
     *
     * For run_created events, the runId parameter should be omitted or empty -
     * the server will generate and return the runId.
     *
     * @param runId - The workflow run ID (empty string for run_created events)
     * @param data - The event to create
     * @param params - Optional parameters for event creation
     * @returns Promise resolving to the created event and affected entity
     */
    create(
      runId: string,
      data: CreateEventRequest,
      params?: CreateEventParams
    ): Promise<EventResult>;
    /**
     * Create multiple events in a single atomic operation.
     * This is more efficient than calling create() multiple times
     * and ensures all events are created atomically.
     *
     * @param runId - The workflow run ID
     * @param data - Array of events to create
     * @param params - Optional parameters for event creation
     * @returns Promise resolving to the created events and affected entities
     */
    createBatch(
      runId: string,
      data: CreateEventRequest[],
      params?: CreateEventParams
    ): Promise<EventResult[]>;
    list(params: ListEventsParams): Promise<PaginatedResponse<Event>>;
    listByCorrelationId(
      params: ListEventsByCorrelationIdParams
    ): Promise<PaginatedResponse<Event>>;
  };

  hooks: {
    get(hookId: string, params?: GetHookParams): Promise<Hook>;
    getByToken(token: string, params?: GetHookParams): Promise<Hook>;
    list(params: ListHooksParams): Promise<PaginatedResponse<Hook>>;
  };
}

/**
 * The "World" interface represents how Workflows are able to communicate with the outside world.
 */
export interface World extends Queue, Storage, Streamer {
  /**
   * A function that will be called to start any background tasks needed by the World implementation.
   * For example, in the case of a queue backed World, this would start the queue processing.
   */
  start?(): Promise<void>;
}
