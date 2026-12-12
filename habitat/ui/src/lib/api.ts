import { getRuntimeConfig } from "@/lib/runtime";

export type TaskStatus =
  "pending" | "running" | "sleeping" | "completed" | "failed" | "cancelled";

export const TASK_STATUSES: TaskStatus[] = [
  "pending",
  "running",
  "sleeping",
  "completed",
  "failed",
  "cancelled",
];

export type Json = unknown;

export interface ActivityBucket {
  start: string;
  /** Too busy to count; extrapolated from a sample. */
  estimated?: boolean;
  completed: number;
  failed: number;
  cancelled: number;
  active: number;
}

export interface Activity {
  windowSeconds: number;
  bucketSeconds: number;
  buckets: ActivityBucket[];
  sampled: boolean;
  created: number;
  completed: number;
  failed: number;
}

export interface QueueStats {
  queueName: string;
  createdAt?: string;
  storageMode?: string;
  defaultPartition?: string;
  partitionLookahead?: string;
  partitionLookback?: string;
  cleanupTtl?: string;
  cleanupLimit?: number;
  detachMode?: string;
  detachMinAge?: string;
  pending: number;
  ready: number;
  running: number;
  sleeping: number;
  oldestReadyAt?: string;
  completed: number;
  failed: number;
  cancelled: number;
  total: number;
  countsExact: boolean;
  taskTableBytes: number;
  activity?: Activity;
  error?: string;
}

export interface RunSummary {
  taskId: string;
  runId: string;
  queueName: string;
  taskName: string;
  status: TaskStatus;
  taskStatus: TaskStatus;
  attempt: number;
  maxAttempts?: number;
  createdAt: string;
  startedAt?: string;
  completedAt?: string;
  failedAt?: string;
  availableAt?: string;
  workerId?: string;
  wakeEvent?: string;
  matchField?: "params" | "failure";
  match?: string;
}

export interface TaskListResponse {
  items: RunSummary[];
  olderCursor?: string;
  newerCursor?: string;
  hasOlder: boolean;
  hasNewer: boolean;
  searchMode?: "id" | "text";
  scanLimited: boolean;
  scannedBack?: string;
}

export interface TaskListQuery {
  q?: string;
  status?: string;
  failedRunScope?: "all" | "terminal";
  queue?: string;
  taskName?: string;
  taskId?: string;
  after?: string;
  before?: string;
  cursor?: string;
  direction?: "older" | "newer";
  limit?: number;
}

export interface Task {
  taskId: string;
  queueName: string;
  taskName: string;
  status: TaskStatus;
  attempts: number;
  maxAttempts?: number;
  enqueuedAt?: string;
  firstStartedAt?: string;
  cancelledAt?: string;
  idempotencyKey?: string;
  lastAttemptRunId?: string;
  params?: Json;
  headers?: Json;
  retryStrategy?: Json;
  cancellation?: Json;
  result?: Json;
}

export interface Run {
  runId: string;
  attempt: number;
  status: TaskStatus;
  workerId?: string;
  claimExpiresAt?: string;
  availableAt?: string;
  wakeEvent?: string;
  eventPayload?: Json;
  createdAt?: string;
  startedAt?: string;
  completedAt?: string;
  failedAt?: string;
  result?: Json;
  failureReason?: Json;
}

export interface Checkpoint {
  stepName: string;
  status: string;
  ownerRunId?: string;
  updatedAt: string;
  size: number;
  state?: Json;
  stateOmitted?: boolean;
}

export interface Wait {
  runId: string;
  stepName: string;
  eventName: string;
  timeoutAt?: string;
  createdAt: string;
  emitted: boolean;
  emittedAt?: string;
}

export interface TaskDetail {
  task: Task;
  runs: Run[];
  runCount: number;
  checkpoints: Checkpoint[];
  waits: Wait[];
}

export interface RunDetail {
  task: Task;
  run: Run;
  checkpoints: Checkpoint[];
  waits: Wait[];
}

export interface EventSummary {
  queueName: string;
  eventName: string;
  emittedAt: string;
  payloadSize: number;
  preview: string;
  awaitedSince?: string;
  waiting: number;
}

export interface EventListResponse {
  items: EventSummary[];
  olderCursor?: string;
}

export interface EventWaiter {
  taskId: string;
  runId: string;
  taskName: string;
  stepName: string;
  timeoutAt?: string;
  createdAt: string;
}

export interface EventDetail {
  queueName: string;
  eventName: string;
  emitted: boolean;
  emittedAt?: string;
  payload?: Json;
  waiters: EventWaiter[];
}

export interface LocatedId {
  kind: "task" | "run";
  queueName: string;
  taskId: string;
  runId?: string;
}

export class APIError extends Error {
  readonly status: number;

  constructor(message: string, status: number) {
    super(message);
    this.status = status;
  }
}

function apiURL(path: string, params?: object): string {
  const url = `${getRuntimeConfig().apiBasePath}${path}`;
  if (!params) return url;
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== "") {
      search.set(key, String(value));
    }
  }
  const query = search.toString();
  return query ? `${url}?${query}` : url;
}

async function request<T>(
  path: string,
  init: RequestInit & { params?: object } = {},
): Promise<T> {
  const { params, ...rest } = init;
  const response = await fetch(apiURL(path, params), {
    ...rest,
    headers: { Accept: "application/json", ...rest.headers },
  });
  if (!response.ok) {
    let message = `Request failed with status ${response.status}`;
    try {
      const payload = await response.json();
      if (typeof payload?.error === "string" && payload.error.trim()) {
        message = payload.error;
      }
    } catch {
      // not JSON
    }
    throw new APIError(message, response.status);
  }
  return (await response.json()) as T;
}

function post<T>(path: string, body: unknown): Promise<T> {
  return request<T>(path, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

export const api = {
  queues: (signal?: AbortSignal) =>
    request<{ queues: QueueStats[]; generatedAt: string }>("/queues", {
      signal,
    }),
  queue: (name: string, window: "1h" | "24h", signal?: AbortSignal) =>
    request<{ queue: QueueStats; generatedAt: string }>(
      `/queues/${encodeURIComponent(name)}`,
      { params: { window }, signal },
    ),
  tasks: (query: TaskListQuery, signal?: AbortSignal) =>
    request<TaskListResponse>("/tasks", { params: query, signal }),
  task: (taskId: string, queue?: string, signal?: AbortSignal) =>
    request<TaskDetail>(`/tasks/${encodeURIComponent(taskId)}`, {
      params: { queue },
      signal,
    }),
  checkpointState: (taskId: string, queue: string, name: string) =>
    request<{ state: Json }>(
      `/tasks/${encodeURIComponent(taskId)}/checkpoints`,
      { params: { queue, name } },
    ),
  run: (runId: string, queue?: string, signal?: AbortSignal) =>
    request<RunDetail>(`/runs/${encodeURIComponent(runId)}`, {
      params: { queue },
      signal,
    }),
  taskNames: (queue?: string, signal?: AbortSignal) =>
    request<{ names: string[] }>("/task-names", { params: { queue }, signal }),
  lookup: (id: string) =>
    request<{ matches: LocatedId[] }>("/lookup", { params: { id } }),
  events: (
    query: {
      queue?: string;
      q?: string;
      state?: "awaited";
      after?: string;
      before?: string;
      cursor?: string;
      limit?: number;
    },
    signal?: AbortSignal,
  ) => request<EventListResponse>("/events", { params: query, signal }),
  event: (queue: string, name: string, signal?: AbortSignal) =>
    request<EventDetail>("/event", { params: { queue, name }, signal }),
  retry: (input: {
    taskId: string;
    queueName: string;
    spawnNewTask?: boolean;
    maxAttempts?: number;
    extraAttempts?: number;
  }) =>
    post<{
      taskId: string;
      runId: string;
      attempt: number;
      created: boolean;
      queueName: string;
    }>("/tasks/retry", input),
  cancel: (input: { taskId: string; queueName: string }) =>
    post<{ taskId: string }>("/tasks/cancel", input),
};

export function errorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  return String(error ?? "Unknown error");
}

const UUID_RE =
  /^[0-9a-f]{8}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{4}-?[0-9a-f]{12}$/i;

export function looksLikeUUID(value: string): boolean {
  return UUID_RE.test(value.trim());
}
