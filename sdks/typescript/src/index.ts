/**
 * Absurd SDK for TypeScript and JavaScript
 */
import * as pg from "pg";
import * as os from "os";
import * as crypto from "crypto";

export type Queryable = Pick<pg.Client, "query"> | Pick<pg.PoolClient, "query">;

export type JsonValue =
  | string
  | number
  | boolean
  | null
  | JsonValue[]
  | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };

export interface RetryStrategy {
  kind: "fixed" | "exponential" | "none";
  baseSeconds?: number;
  factor?: number;
  maxSeconds?: number;
}

export interface CancellationPolicy {
  maxDuration?: number;
  maxDelay?: number;
}

export interface SpawnOptions {
  maxAttempts?: number;
  retryStrategy?: RetryStrategy;
  headers?: JsonObject;
  queue?: string;
  cancellation?: CancellationPolicy;
  idempotencyKey?: string;
}

export type QueueStorageMode = "unpartitioned" | "partitioned";

export type QueueDetachMode = "none" | "empty";

export interface QueuePolicyOptions {
  partitionLookahead?: string;
  partitionLookback?: string;
  cleanupTtl?: string;
  cleanupLimit?: number;
  detachMode?: QueueDetachMode;
  detachMinAge?: string;
}

export interface CreateQueueOptions extends QueuePolicyOptions {
  storageMode?: QueueStorageMode;
}

export interface QueuePolicy {
  queueName: string;
  storageMode: QueueStorageMode;
  partitionLookahead: string;
  partitionLookback: string;
  cleanupTtl: string;
  cleanupLimit: number;
  detachMode: QueueDetachMode;
  detachMinAge: string;
}

export interface RetryTaskOptions {
  queue?: string;
  maxAttempts?: number;
  spawnNewTask?: boolean;
}

export interface ClaimedTask {
  run_id: string;
  claim_token?: string;
  task_id: string;
  task_name: string;
  attempt: number;
  params: JsonValue;
  retry_strategy: JsonValue;
  max_attempts: number | null;
  headers: JsonObject | null;
  wake_event: string | null;
  event_payload: JsonValue | null;
}

export interface WorkerOptions {
  workerId?: string;
  claimTimeout?: number;
  batchSize?: number;
  concurrency?: number;
  pollInterval?: number;
  onError?: (error: Error) => void;
  fatalOnLeaseTimeout?: boolean;
}

interface Worker {
  close(): Promise<void>;
}

interface CheckpointRow {
  checkpoint_name: string;
  state: JsonValue;
  status: string;
  owner_run_id: string;
  updated_at: Date;
}

export interface SpawnResult {
  taskID: string;
  runID: string;
  attempt: number;
  created: boolean;
}

export type TaskResultState =
  | "pending"
  | "running"
  | "sleeping"
  | "completed"
  | "failed"
  | "cancelled";

export type TaskResultSnapshot =
  | { state: "pending" | "running" | "sleeping" }
  | { state: "completed"; result: JsonValue | null }
  | { state: "failed"; failure: JsonValue | null }
  | { state: "cancelled" };

export type AwaitedEvent<T = JsonValue> = { name: string; payload: T };

export type TaskHandler<P = any, R = any> = (
  params: P,
  ctx: TaskContext,
) => Promise<R>;

/**
 * Internal exception that is thrown to suspend a run.  As a user
 * you should never see this exception.
 */
export class SuspendTask extends Error {
  constructor() {
    super("Task suspended");
    this.name = "SuspendTask";
  }
}

/**
 * Internal exception that is thrown to cancel a run.  As a user
 * you should never see this exception.
 */
export class CancelledTask extends Error {
  constructor() {
    super("Task cancelled");
    this.name = "CancelledTask";
  }
}

/**
 * Internal exception thrown when the current run has already failed (for
 * example due to claim timeout) and can no longer make progress.
 */
export class FailedTask extends Error {
  constructor() {
    super("Task already failed");
    this.name = "FailedTask";
  }
}

export class LostClaimError extends Error {
  constructor() {
    super("Worker claim lost");
    this.name = "LostClaimError";
  }
}

/**
 * This error is thrown when awaiting an event ran into a timeout.
 */
export class TimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "TimeoutError";
  }
}

export interface TaskRegistrationOptions {
  name: string;
  queue?: string;
  defaultMaxAttempts?: number;
  defaultCancellation?: CancellationPolicy;
}

interface Log {
  log(...args: any[]): void;
  info(...args: any[]): void;
  warn(...args: any[]): void;
  error(...args: any[]): void;
}

/**
 * Hooks for customizing Absurd behavior.
 *
 * These hooks allow integration with tracing systems, correlation ID propagation,
 * and other cross-cutting concerns.
 */
export interface AbsurdHooks {
  /**
   * Called before spawning a task. Can modify spawn options (including headers).
   * Use this to inject trace IDs, correlation IDs, or other context from
   * AsyncLocalStorage into the task.
   */
  beforeSpawn?: (
    taskName: string,
    params: JsonValue,
    options: SpawnOptions,
  ) => SpawnOptions | Promise<SpawnOptions>;

  /**
   * Wraps task execution. Must call and return the result of execute().
   * Use this to restore context (e.g., into AsyncLocalStorage) before the
   * task handler runs, ensuring all code within the task has access to it.
   */
  wrapTaskExecution?: <T>(
    ctx: TaskContext,
    execute: () => Promise<T>,
  ) => Promise<T>;
}

export interface AbsurdOptions {
  db?: pg.Pool | string;
  queueName?: string;
  defaultMaxAttempts?: number;
  log?: Log;
  hooks?: AbsurdHooks;
}

interface RegisteredTask {
  name: string;
  queue: string;
  defaultMaxAttempts?: number;
  defaultCancellation?: CancellationPolicy;
  handler: TaskHandler<any, any>;
}

/**
 * Handle returned by `beginStep()` for decomposed step execution.
 *
 * A handle represents one concrete checkpoint slot (including automatic
 * numbering for repeated step names).
 *
 * This is a discriminated union keyed by `done` so TypeScript can narrow:
 *
 * ```ts
 * if (handle.done) {
 *   // handle.state is T here
 * }
 * ```
 */
export type StepHandle<T = JsonValue> = {
  readonly name: string;
  readonly checkpointName: string;
} & (
  | {
      readonly done: false;
      readonly state?: never;
    }
  | {
      readonly done: true;
      readonly state: T;
    }
);

export class TaskContext {
  private stepNameCounter: Map<string, number> = new Map();
  private readonly log: Log;
  /** The ID of the task being executed. */
  readonly taskID: string;
  private readonly con: Queryable;
  /** The name of the queue the task was claimed from. */
  readonly queueName: string;
  private readonly task: ClaimedTask;
  private readonly checkpointCache: Map<string, JsonValue>;
  private readonly claimTimeout: number;
  private readonly onLeaseExtended: (leaseSeconds: number) => void;

  private constructor(
    log: Log,
    taskID: string,
    con: Queryable,
    queueName: string,
    task: ClaimedTask,
    checkpointCache: Map<string, JsonValue>,
    claimTimeout: number,
    onLeaseExtended: (leaseSeconds: number) => void,
  ) {
    this.log = log;
    this.taskID = taskID;
    this.con = con;
    this.queueName = queueName;
    this.task = task;
    this.checkpointCache = checkpointCache;
    this.claimTimeout = claimTimeout;
    this.onLeaseExtended = onLeaseExtended;
  }

  /**
   * The ID of the run (attempt) currently executing this task.
   */
  get runID(): string {
    return this.task.run_id;
  }

  /**
   * The registered name of the task being executed.
   */
  get taskName(): string {
    return this.task.task_name;
  }

  /**
   * The current attempt number, starting at 1.
   */
  get attempt(): number {
    return this.task.attempt;
  }

  /**
   * Returns all headers attached to this task.
   */
  get headers(): Readonly<JsonObject> {
    return this.task.headers ?? {};
  }

  static async create(args: {
    log: Log;
    taskID: string;
    con: Queryable;
    queueName: string;
    task: ClaimedTask;
    claimTimeout: number;
    onLeaseExtended: (leaseSeconds: number) => void;
  }): Promise<TaskContext> {
    const { log, taskID, con, queueName, task, claimTimeout, onLeaseExtended } =
      args;
    const result = await con.query<CheckpointRow>(
      `SELECT checkpoint_name, state, status, owner_run_id, updated_at
       FROM absurd.get_task_checkpoint_states($1, $2, $3)`,
      [queueName, task.task_id, task.run_id],
    );
    const cache = new Map<string, JsonValue>();
    for (const row of result.rows) {
      cache.set(row.checkpoint_name, row.state);
    }
    return new TaskContext(
      log,
      taskID,
      con,
      queueName,
      task,
      cache,
      claimTimeout,
      onLeaseExtended,
    );
  }

  /**
   * Runs an idempotent step identified by name; caches and reuses its result across retries.
   * @param name Unique checkpoint name for this step.
   * @param fn Async function computing the step result (must be JSON-serializable).
   */
  async step<T>(name: string, fn: () => Promise<T>): Promise<T> {
    const handle = await this.beginStep<T>(name);
    if (handle.done) {
      return handle.state;
    }

    const rv = await fn();
    return await this.completeStep(handle, rv);
  }

  /**
   * Starts a step and checks whether its checkpoint already exists.
   *
   * Use together with `completeStep()` when you need to decompose step handling
   * across two calls (for example to integrate with external loops that expose
   * before/after hooks).
   */
  async beginStep<T = JsonValue>(name: string): Promise<StepHandle<T>> {
    const checkpointName = this.getCheckpointName(name);
    const state = await this.lookupCheckpoint(checkpointName);
    return state !== undefined
      ? {
          name,
          checkpointName,
          done: true,
          state: state as T,
        }
      : {
          name,
          checkpointName,
          done: false,
        };
  }

  /**
   * Completes a step started with `beginStep()` by persisting its state.
   *
   * If the handle is already done, this returns the cached state.
   */
  async completeStep<T>(handle: StepHandle<T>, value: T): Promise<T> {
    if (handle.done) {
      return handle.state;
    }
    await this.persistCheckpoint(handle.checkpointName, value as JsonValue);
    return value;
  }

  /**
   * Suspends the task until the given duration (seconds) elapses.
   * @param stepName Checkpoint name for this wait.
   * @param duration Duration to wait in seconds.
   */
  async sleepFor(stepName: string, duration: number): Promise<void> {
    return await this.sleepUntil(
      stepName,
      new Date(Date.now() + duration * 1000),
    );
  }

  /**
   * Suspends the task until the specified time.
   * @param stepName Checkpoint name for this wait.
   * @param wakeAt Absolute time when the task should resume.
   */
  async sleepUntil(stepName: string, wakeAt: Date): Promise<void> {
    const checkpointName = this.getCheckpointName(stepName);
    const state = await this.lookupCheckpoint(checkpointName);
    let actualWakeAt = typeof state === "string" ? new Date(state) : wakeAt;
    if (!state) {
      await this.persistCheckpoint(checkpointName, wakeAt.toISOString());
    }

    const remainingMs = actualWakeAt.getTime() - Date.now();
    if (remainingMs > 0) {
      await this.scheduleRunAfter(remainingMs / 1000);
      throw new SuspendTask();
    }
  }

  private getCheckpointName(name: string): string {
    const count = (this.stepNameCounter.get(name) ?? 0) + 1;
    this.stepNameCounter.set(name, count);
    const actualStepName = count === 1 ? name : `${name}#${count}`;
    return actualStepName;
  }

  private async lookupCheckpoint(
    checkpointName: string,
  ): Promise<JsonValue | undefined> {
    const cached = this.checkpointCache.get(checkpointName);
    if (cached !== undefined) {
      return cached;
    }

    const result = await this.con.query<CheckpointRow>(
      `SELECT checkpoint_name, state, status, owner_run_id, updated_at
       FROM absurd.get_task_checkpoint_state($1, $2, $3)`,
      [this.queueName, this.task.task_id, checkpointName],
    );
    if (result.rows.length > 0) {
      const state = result.rows[0].state;
      this.checkpointCache.set(checkpointName, state);
      return state;
    }
    return undefined;
  }

  private async persistCheckpoint(
    checkpointName: string,
    value: JsonValue,
  ): Promise<void> {
    await queryClaim(
      this.con,
      this.task,
      `SELECT absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6)`,
      [
        this.queueName,
        this.task.task_id,
        checkpointName,
        JSON.stringify(value),
        this.task.run_id,
        this.claimTimeout,
      ],
    );
    this.checkpointCache.set(checkpointName, value);
    this.onLeaseExtended(this.claimTimeout);
  }

  private async scheduleRunAfter(seconds: number): Promise<void> {
    await queryClaim(
      this.con,
      this.task,
      `SELECT absurd.schedule_run($1, $2, absurd.current_time() + make_interval(secs => $3::double precision))`,
      [this.queueName, this.task.run_id, seconds],
    );
  }

  /**
   * Waits for an event by name and returns its payload; optionally sets a custom step name and timeout (seconds).
   * @param eventName Event identifier to wait for.
   * @param options.stepName Optional checkpoint name (defaults to $awaitEvent:<eventName>).
   * @param options.timeout Optional timeout in seconds.
   * @throws TimeoutError If the event is not received before the timeout.
   */
  async awaitEvent(
    eventName: string,
    options?: { stepName?: string; timeout?: number },
  ): Promise<JsonValue> {
    // the default step name is derived from the event name.
    const stepName = options?.stepName || `$awaitEvent:${eventName}`;
    let timeout: number | null = null;
    if (
      options?.timeout !== undefined &&
      Number.isFinite(options?.timeout) &&
      options?.timeout >= 0
    ) {
      timeout = Math.floor(options?.timeout);
    }
    const checkpointName = this.getCheckpointName(stepName);
    const cached = await this.lookupCheckpoint(checkpointName);
    if (cached !== undefined) {
      return cached as JsonValue;
    }
    if (
      this.task.wake_event === eventName &&
      (this.task.event_payload === null ||
        this.task.event_payload === undefined)
    ) {
      this.task.wake_event = null;
      this.task.event_payload = null;
      throw new TimeoutError(`Timed out waiting for event "${eventName}"`);
    }

    const result = await queryClaim(
      this.con,
      this.task,
      `SELECT should_suspend, payload
        FROM absurd.await_event($1, $2, $3, $4, $5, $6)`,
      [
        this.queueName,
        this.task.task_id,
        this.task.run_id,
        checkpointName,
        eventName,
        timeout,
      ],
    );

    if (result.rows.length === 0) {
      throw new Error("Failed to await event");
    }

    const { should_suspend, payload } = result.rows[0];

    if (!should_suspend) {
      this.checkpointCache.set(checkpointName, payload);
      this.task.event_payload = null;
      return payload;
    }

    throw new SuspendTask();
  }

  /**
   * Waits for the first of several events and returns its name and payload; optionally sets a custom step name and timeout (seconds).
   * If one of the events was already emitted, returns the earliest emitted one at once.
   * @param eventNames Event identifiers to wait for.
   * @param options.stepName Optional checkpoint name (defaults to $awaitAnyEvent:<sha256 of the sorted, de-duplicated event names>).
   * @param options.timeout Optional timeout in seconds.
   * @returns The received event, or null if the timeout passed first. The timeout is durable on replay.
   */
  async awaitAnyEvent<T = JsonValue>(
    eventNames: string[],
    options?: { stepName?: string; timeout?: number },
  ): Promise<AwaitedEvent<T> | null> {
    const stepName = options?.stepName || awaitAnyEventStepName(eventNames);
    let timeout: number | null = null;
    if (
      options?.timeout !== undefined &&
      Number.isFinite(options?.timeout) &&
      options?.timeout >= 0
    ) {
      timeout = Math.floor(options?.timeout);
    }
    const checkpointName = this.getCheckpointName(stepName);
    const cached = await this.lookupCheckpoint(checkpointName);
    if (cached !== undefined) {
      return awaitedEventFromCheckpoint<T>(cached);
    }

    const result = await queryClaim(
      this.con,
      this.task,
      `SELECT should_suspend, event_name, payload
        FROM absurd.await_any_event($1, $2, $3, $4, $5, $6)`,
      [
        this.queueName,
        this.task.task_id,
        this.task.run_id,
        checkpointName,
        eventNames,
        timeout,
      ],
    );

    if (result.rows.length === 0) {
      throw new Error("Failed to await events");
    }

    const { should_suspend, event_name, payload } = result.rows[0];

    if (!should_suspend) {
      const state: JsonValue = { event_name, payload };
      this.checkpointCache.set(checkpointName, state);
      this.task.event_payload = null;
      return awaitedEventFromCheckpoint<T>(state);
    }

    throw new SuspendTask();
  }

  /**
   * Awaits another task's terminal result by polling.
   *
   * This helper must target a different queue than the current task context to
   * avoid worker-slot deadlocks.
   */
  async awaitTaskResult(
    taskID: string,
    options: { queue?: string; timeout?: number; stepName?: string } = {},
  ): Promise<TaskResultSnapshot> {
    const queue = validateQueueName(options.queue ?? this.queueName);
    if (queue === this.queueName) {
      throw new Error(
        "TaskContext.awaitTaskResult cannot wait on tasks in the same queue because this can deadlock workers. Spawn the child in a different queue and pass options.queue.",
      );
    }

    const stepName = options.stepName ?? `$awaitTaskResult:${taskID}`;

    return await this.step(stepName, async () => {
      const heartbeatIntervalMs = Math.max(
        500,
        Math.floor((this.claimTimeout * 1000) / 2),
      );
      let nextHeartbeatAt = Date.now() + heartbeatIntervalMs;

      return await awaitTaskResultWithBackoff(
        () => fetchTaskResultSnapshot(this.con, queue, taskID),
        taskID,
        options.timeout,
        async () => {
          const now = Date.now();
          if (now >= nextHeartbeatAt) {
            await this.heartbeat();
            nextHeartbeatAt = Date.now() + heartbeatIntervalMs;
          }
        },
      );
    });
  }

  /**
   * Extends the current run's lease by the given seconds (defaults to the original claim timeout).
   * @param seconds Lease extension in seconds.
   */
  async heartbeat(seconds?: number): Promise<void> {
    const leaseSeconds = seconds ?? this.claimTimeout;
    await queryClaim(
      this.con,
      this.task,
      `SELECT absurd.extend_claim($1, $2, $3)`,
      [this.queueName, this.task.run_id, leaseSeconds],
    );
    this.onLeaseExtended(leaseSeconds);
  }

  /**
   * Emits an event to this task's queue with an optional payload.
   * Event payloads are immutable per name: first emit wins.
   * @param eventName Non-empty event name.
   * @param payload Optional JSON-serializable payload.
   */
  async emitEvent(eventName: string, payload?: JsonValue): Promise<void> {
    if (!eventName) {
      throw new Error("eventName must be a non-empty string");
    }
    await this.con.query(`SELECT absurd.emit_event($1, $2, $3)`, [
      this.queueName,
      eventName,
      JSON.stringify(payload ?? null),
    ]);
  }
}

/**
 * The Absurd SDK Client.
 *
 * Instanciate this class and keep it around to interact with Absurd.
 */
export class Absurd {
  private readonly con: Queryable;
  private claimQuery?: Promise<string>;
  private ownedPool: boolean;
  private readonly queueName: string;
  private readonly defaultMaxAttempts: number;
  private registry = new Map<string, RegisteredTask>();
  private readonly log: Log;
  private worker: Worker | null = null;
  private readonly hooks: AbsurdHooks;

  constructor(options: AbsurdOptions | string | pg.Pool = {}) {
    if (typeof options === "string" || isQueryable(options)) {
      options = { db: options };
    }

    const validatedQueueName = validateQueueName(
      options?.queueName ?? "default",
    );

    let connectionOrUrl = options.db;
    if (!connectionOrUrl) {
      connectionOrUrl =
        process.env.ABSURD_DATABASE_URL ||
        process.env.PGDATABASE ||
        "postgresql://localhost/absurd";
    }
    if (typeof connectionOrUrl === "string") {
      this.con = new pg.Pool({ connectionString: connectionOrUrl });
      this.ownedPool = true;
    } else {
      this.con = connectionOrUrl;
      this.ownedPool = false;
    }
    this.queueName = validatedQueueName;
    this.defaultMaxAttempts = options?.defaultMaxAttempts ?? 5;
    this.log = options?.log ?? console;
    this.hooks = options?.hooks ?? {};
  }

  /**
   * Returns a new client that uses the provided connection for queries; set owned=true to close it with close().
   * @param con Connection to bind to.
   * @param owned If true, the bound client will close this connection on close().
   */
  bindToConnection(con: Queryable, owned: boolean = false): Absurd {
    const bound = new Absurd({
      db: con as any, // this is okay because we ensure the invariant later
      queueName: this.queueName,
      defaultMaxAttempts: this.defaultMaxAttempts,
      log: this.log,
      hooks: this.hooks,
    });
    bound.registry = this.registry;
    bound.ownedPool = owned;
    return bound;
  }

  /**
   * Registers a task handler by name (optionally specifying queue, defaultMaxAttempts, and defaultCancellation).
   * @param options.name Task name.
   * @param options.queue Optional queue name (defaults to client queue).
   * @param options.defaultMaxAttempts Optional default max attempts.
   * @param options.defaultCancellation Optional default cancellation policy.
   * @param handler Async task handler.
   */
  registerTask<P = any, R = any>(
    options: TaskRegistrationOptions,
    handler: TaskHandler<P, R>,
  ): void {
    if (!options?.name) {
      throw new Error("Task registration requires a name");
    }
    if (
      options.defaultMaxAttempts !== undefined &&
      options.defaultMaxAttempts < 1
    ) {
      throw new Error("defaultMaxAttempts must be at least 1");
    }
    if (options.defaultCancellation) {
      normalizeCancellation(options.defaultCancellation);
    }
    const queue = options.queue ?? this.queueName;

    this.registry.set(options.name, {
      name: options.name,
      queue: validateQueueName(queue),
      defaultMaxAttempts: options.defaultMaxAttempts,
      defaultCancellation: options.defaultCancellation,
      handler: handler as TaskHandler<any, any>,
    });
  }

  /**
   * Creates a queue (defaults to this client's queue).
   *
   * Backward-compatible forms:
   * - createQueue("name")
   * - createQueue("name", { storageMode: "partitioned" })
   */
  async createQueue(
    queueName?: string,
    options: CreateQueueOptions = {},
  ): Promise<void> {
    const queue = validateQueueName(queueName ?? this.queueName);

    let storageMode: QueueStorageMode = options.storageMode ?? "unpartitioned";

    if (storageMode !== "unpartitioned" && storageMode !== "partitioned") {
      throw new Error(`Invalid queue storage mode: ${String(storageMode)}`);
    }

    if (storageMode === "unpartitioned") {
      await this.con.query(`SELECT absurd.create_queue($1)`, [queue]);
    } else {
      await this.con.query(`SELECT absurd.create_queue($1, $2)`, [
        queue,
        storageMode,
      ]);
    }

    await this.setQueuePolicy(queue, options);
  }

  private buildQueuePolicyPayload(
    options: QueuePolicyOptions,
  ): Record<string, unknown> {
    const policy: Record<string, unknown> = {};

    if (options.partitionLookahead !== undefined) {
      policy.partition_lookahead = options.partitionLookahead;
    }

    if (options.partitionLookback !== undefined) {
      policy.partition_lookback = options.partitionLookback;
    }

    if (options.cleanupTtl !== undefined) {
      policy.cleanup_ttl = options.cleanupTtl;
    }

    if (options.cleanupLimit !== undefined) {
      policy.cleanup_limit = options.cleanupLimit;
    }

    if (options.detachMode !== undefined) {
      policy.detach_mode = options.detachMode;
    }

    if (options.detachMinAge !== undefined) {
      policy.detach_min_age = options.detachMinAge;
    }

    return policy;
  }

  /**
   * Updates queue maintenance policy fields.
   */
  async setQueuePolicy(
    queueName?: string,
    options: QueuePolicyOptions = {},
  ): Promise<void> {
    const queue = validateQueueName(queueName ?? this.queueName);
    const policy = this.buildQueuePolicyPayload(options);
    if (Object.keys(policy).length === 0) {
      return;
    }

    await this.con.query(`SELECT absurd.set_queue_policy($1, $2::jsonb)`, [
      queue,
      JSON.stringify(policy),
    ]);
  }

  /**
   * Fetches queue maintenance policy fields.
   */
  async getQueuePolicy(queueName?: string): Promise<QueuePolicy | null> {
    const queue = validateQueueName(queueName ?? this.queueName);
    const result = await this.con.query<{
      queue_name: string;
      storage_mode: string;
      partition_lookahead: string;
      partition_lookback: string;
      cleanup_ttl: string;
      cleanup_limit: number;
      detach_mode: string;
      detach_min_age: string;
    }>(
      `
        SELECT
          queue_name,
          storage_mode,
          partition_lookahead::text,
          partition_lookback::text,
          cleanup_ttl::text as cleanup_ttl,
          cleanup_limit,
          detach_mode,
          detach_min_age::text
        FROM absurd.get_queue_policy($1)
      `,
      [queue],
    );

    if (result.rows.length === 0) {
      return null;
    }

    const row = result.rows[0];

    return {
      queueName: row.queue_name,
      storageMode: row.storage_mode as QueueStorageMode,
      partitionLookahead: row.partition_lookahead,
      partitionLookback: row.partition_lookback,
      cleanupTtl: row.cleanup_ttl,
      cleanupLimit: row.cleanup_limit,
      detachMode: row.detach_mode as QueueDetachMode,
      detachMinAge: row.detach_min_age,
    };
  }

  /**
   * Drops a queue (defaults to this client's queue).
   * @param queueName Queue name to drop.
   */
  async dropQueue(queueName?: string): Promise<void> {
    const queue = validateQueueName(queueName ?? this.queueName);
    await this.con.query(`SELECT absurd.drop_queue($1)`, [queue]);
  }

  /**
   * Lists all queue names.
   * @returns Array of queue names.
   */
  async listQueues(): Promise<Array<string>> {
    const result = await this.con.query(`SELECT * FROM absurd.list_queues()`);
    const rv = [];
    for (const row of result.rows) {
      rv.push(row.queue_name);
    }
    return rv;
  }

  /**
   * Spawns a task execution by enqueueing it for processing. The task will be picked up by a worker
   * and executed with the provided parameters. Returns identifiers that can be used to track or cancel the task.
   *
   * For registered tasks, the queue and defaults are inferred from registration. For unregistered tasks,
   * you must provide options.queue.
   *
   * @param taskName Name of the task to spawn (must be registered or provide options.queue).
   * @param params JSON-serializable parameters passed to the task handler.
   * @param options Configure queue, maxAttempts, retryStrategy, headers, and cancellation policies.
   * @returns Object containing taskID (unique task identifier), runID (current attempt identifier), and attempt number.
   * @throws Error If the task is unregistered without a queue, or if the queue mismatches registration.
   */
  async spawn<P = any>(
    taskName: string,
    params: P,
    options: SpawnOptions = {},
  ): Promise<SpawnResult> {
    const registration = this.registry.get(taskName);
    let queue: string | undefined;
    if (registration) {
      queue = registration.queue;
      if (options.queue !== undefined) {
        const requestedQueue = validateQueueName(options.queue);
        if (requestedQueue !== registration.queue) {
          throw new Error(
            `Task "${taskName}" is registered for queue "${registration.queue}" but spawn requested queue "${options.queue}".`,
          );
        }
      }
    } else if (options.queue === undefined) {
      throw new Error(
        `Task "${taskName}" is not registered. Provide options.queue when spawning unregistered tasks.`,
      );
    } else {
      queue = validateQueueName(options.queue);
    }

    const effectiveMaxAttempts =
      options.maxAttempts !== undefined
        ? options.maxAttempts
        : (registration?.defaultMaxAttempts ?? this.defaultMaxAttempts);
    const effectiveCancellation =
      options.cancellation !== undefined
        ? options.cancellation
        : registration?.defaultCancellation;

    let effectiveOptions: SpawnOptions = {
      ...options,
      maxAttempts: effectiveMaxAttempts,
      cancellation: effectiveCancellation,
    };

    if (this.hooks.beforeSpawn) {
      effectiveOptions = await this.hooks.beforeSpawn(
        taskName,
        params as JsonValue,
        effectiveOptions,
      );
    }

    const normalizedOptions = normalizeSpawnOptions(effectiveOptions);

    const result = await this.con.query<{
      task_id: string;
      run_id: string;
      attempt: number;
      created: boolean;
    }>(
      `SELECT task_id, run_id, attempt, created
       FROM absurd.spawn_task($1, $2, $3, $4)`,
      [
        queue,
        taskName,
        JSON.stringify(params),
        JSON.stringify(normalizedOptions),
      ],
    );

    if (result.rows.length === 0) {
      throw new Error("Failed to spawn task");
    }

    const row = result.rows[0];
    return {
      taskID: row.task_id,
      runID: row.run_id,
      attempt: row.attempt,
      created: row.created,
    };
  }

  /**
   * Emits an event with an optional payload on the specified or default queue.
   * Event payloads are immutable per name: first emit wins.
   * @param eventName Non-empty event name.
   * @param payload Optional JSON-serializable payload.
   * @param queueName Queue to emit to (defaults to this client's queue).
   */
  async emitEvent(
    eventName: string,
    payload?: JsonValue,
    queueName?: string,
  ): Promise<void> {
    if (!eventName) {
      throw new Error("eventName must be a non-empty string");
    }
    const queue = validateQueueName(queueName ?? this.queueName);
    await this.con.query(`SELECT absurd.emit_event($1, $2, $3)`, [
      queue,
      eventName,
      JSON.stringify(payload ?? null),
    ]);
  }

  /**
   * Fetches the current result snapshot for a task.
   * Returns null if the task does not exist in the selected queue.
   */
  async fetchTaskResult(
    taskID: string,
    options: { queue?: string } = {},
  ): Promise<TaskResultSnapshot | null> {
    const queue = validateQueueName(options.queue ?? this.queueName);
    return await fetchTaskResultSnapshot(this.con, queue, taskID);
  }

  /**
   * Awaits a task's terminal result by polling with exponential backoff.
   */
  async awaitTaskResult(
    taskID: string,
    options: { queue?: string; timeout?: number } = {},
  ): Promise<TaskResultSnapshot> {
    const queue = validateQueueName(options.queue ?? this.queueName);
    return await awaitTaskResultWithBackoff(
      () => fetchTaskResultSnapshot(this.con, queue, taskID),
      taskID,
      options.timeout,
    );
  }

  /**
   * Retries a failed task by either extending attempts on the same task or
   * spawning a brand-new task with the original inputs.
   */
  async retryTask(
    taskID: string,
    options: RetryTaskOptions = {},
  ): Promise<SpawnResult> {
    const queue = validateQueueName(options.queue ?? this.queueName);
    const payload: JsonObject = {};

    if (options.maxAttempts !== undefined) {
      payload.max_attempts = options.maxAttempts;
    }
    if (options.spawnNewTask) {
      payload.spawn_new = true;
    }

    const result = await this.con.query<{
      task_id: string;
      run_id: string;
      attempt: number;
      created: boolean;
    }>(
      `SELECT task_id, run_id, attempt, created
       FROM absurd.retry_task($1, $2, $3)`,
      [queue, taskID, JSON.stringify(payload)],
    );

    if (result.rows.length === 0) {
      throw new Error("Failed to retry task");
    }

    const row = result.rows[0];
    return {
      taskID: row.task_id,
      runID: row.run_id,
      attempt: row.attempt,
      created: row.created,
    };
  }

  /**
   * Cancels a task by ID on the specified or default queue; running tasks stop at the next checkpoint/heartbeat.
   * @param taskID Task identifier to cancel.
   * @param queueName Queue name (defaults to this client's queue).
   */
  async cancelTask(taskID: string, queueName?: string): Promise<void> {
    const queue = validateQueueName(queueName ?? this.queueName);
    await this.con.query(`SELECT absurd.cancel_task($1, $2)`, [queue, taskID]);
  }

  async claimTasks(options?: {
    batchSize?: number;
    claimTimeout?: number;
    workerId?: string;
  }): Promise<ClaimedTask[]> {
    const {
      batchSize: count = 1,
      claimTimeout = 120,
      workerId = "worker",
    } = options ?? {};

    this.claimQuery ??= this.con
      .query<{ supported: boolean }>(
        "SELECT to_regprocedure('absurd.claim_task_with_token(text,text,integer,integer)') IS NOT NULL AS supported",
      )
      .then(({ rows }) =>
        rows[0].supported
          ? "SELECT * FROM absurd.claim_task_with_token($1, $2, $3, $4)"
          : "SELECT * FROM absurd.claim_task($1, $2, $3, $4)",
      )
      .catch((err) => {
        this.claimQuery = undefined;
        throw err;
      });
    const result = await this.con.query<ClaimedTask>(await this.claimQuery, [
      this.queueName,
      workerId,
      claimTimeout,
      count,
    ]);

    return result.rows;
  }

  /**
   * Claims up to batchSize tasks and processes them sequentially using the given workerId and claimTimeout.
   * @param workerId Worker identifier.
   * @param claimTimeout Lease duration in seconds.
   * @param batchSize Maximum number of tasks to process.
   * Note: For parallel processing, use startWorker().
   */
  async workBatch(
    workerId: string = "worker",
    claimTimeout: number = 120,
    batchSize: number = 1,
  ): Promise<void> {
    const tasks = await this.claimTasks({ batchSize, claimTimeout, workerId });

    for (const task of tasks) {
      await this.executeTask(task, claimTimeout);
    }
  }

  /**
   * Starts a background worker that continuously polls for and processes tasks from the queue.
   * The worker will claim tasks up to the configured concurrency limit and process them in parallel.
   *
   * Tasks are claimed with a lease (claimTimeout) that prevents other workers from processing them.
   * The lease is automatically extended when tasks write checkpoints or call heartbeat(). If a worker
   * crashes or stops making progress, the lease expires and another worker can claim the task.
   *
   * @param options Configure worker behavior:
   *   - concurrency: Max parallel tasks (default: 1)
   *   - claimTimeout: Task lease duration in seconds (default: 120)
   *   - batchSize: Tasks to claim per poll (default: concurrency)
   *   - pollInterval: Seconds between polls when idle (default: 0.25)
   *   - workerId: Worker identifier for tracking (default: hostname:pid)
   *   - onError: Error handler called for execution failures
   *   - fatalOnLeaseTimeout: Terminate process if task exceeds 2x claimTimeout (default: true)
   * @returns Worker instance with close() method for graceful shutdown.
   */
  async startWorker(options: WorkerOptions = {}): Promise<Worker> {
    const {
      workerId = `${os.hostname?.() || "host"}:${process.pid}`,
      claimTimeout = 120,
      concurrency = 1,
      batchSize,
      pollInterval = 0.25,
      onError = (err) => this.log.error("Worker error:", err),
      fatalOnLeaseTimeout = true,
    } = options;
    const effectiveBatchSize = batchSize ?? concurrency;
    let running = true;
    let workerLoopPromise: Promise<void>;
    const executing = new Set<Promise<void>>();
    let availabilityPromise: Promise<void> | null = null;
    let availabilityResolve: (() => void) | null = null;
    let sleepTimer: NodeJS.Timeout | null = null;

    const notifyAvailability = () => {
      if (sleepTimer) {
        clearTimeout(sleepTimer);
        sleepTimer = null;
      }
      if (availabilityResolve) {
        availabilityResolve();
        availabilityResolve = null;
        availabilityPromise = null;
      }
    };

    const waitForAvailability = async () => {
      if (!availabilityPromise) {
        availabilityPromise = new Promise<void>((resolve) => {
          availabilityResolve = resolve;
          sleepTimer = setTimeout(() => {
            sleepTimer = null;
            availabilityResolve = null;
            availabilityPromise = null;
            resolve();
          }, pollInterval * 1000);
        });
      }
      await availabilityPromise;
    };

    const worker: Worker = {
      close: async () => {
        running = false;
        await workerLoopPromise;
      },
    };

    this.worker = worker;
    workerLoopPromise = (async () => {
      while (running) {
        try {
          if (executing.size >= concurrency) {
            await waitForAvailability();
            continue;
          }

          const availableCapacity = Math.max(concurrency - executing.size, 0);
          const toClaim = Math.min(effectiveBatchSize, availableCapacity);

          if (toClaim <= 0) {
            await waitForAvailability();
            continue;
          }

          const messages = await this.claimTasks({
            batchSize: toClaim,
            claimTimeout: claimTimeout,
            workerId,
          });

          if (messages.length === 0) {
            await waitForAvailability();
            continue;
          }

          for (const task of messages) {
            const promise = this.executeTask(task, claimTimeout, {
              fatalOnLeaseTimeout,
            })
              .catch((err) => onError(err as Error))
              .finally(() => {
                executing.delete(promise);
                notifyAvailability();
              });
            executing.add(promise);
          }
        } catch (err) {
          onError(err as Error);
          await waitForAvailability();
        }
      }
      await Promise.allSettled(executing);
    })();

    return worker;
  }

  /**
   * Stops any running worker and closes the underlying pool if owned.
   */
  async close(): Promise<void> {
    if (this.worker) {
      await this.worker.close();
    }

    if (this.ownedPool) {
      await (this.con as pg.Pool).end();
    }
  }

  async executeTask(
    task: ClaimedTask,
    claimTimeout: number,
    options?: { fatalOnLeaseTimeout?: boolean },
  ): Promise<void> {
    let warnTimer: NodeJS.Timeout | null = null;
    let fatalTimer: NodeJS.Timeout | null = null;

    const taskLabel = `${task.task_name} (${task.task_id})`;
    const clearLeaseTimers = () => {
      if (warnTimer) {
        clearTimeout(warnTimer);
        warnTimer = null;
      }
      if (fatalTimer) {
        clearTimeout(fatalTimer);
        fatalTimer = null;
      }
    };
    const scheduleLeaseTimers = (leaseSeconds: number) => {
      clearLeaseTimers();
      if (leaseSeconds <= 0) {
        return;
      }

      warnTimer = setTimeout(() => {
        this.log.warn(
          `task ${taskLabel} exceeded claim timeout of ${leaseSeconds}s`,
        );
      }, leaseSeconds * 1000);

      if (options?.fatalOnLeaseTimeout) {
        fatalTimer = setTimeout(
          () => {
            this.log.error(
              `task ${taskLabel} exceeded claim timeout of ${leaseSeconds}s by more than 100%; terminating process`,
            );
            process.exit(1);
          },
          leaseSeconds * 1000 * 2,
        );
      }
    };

    const registration = this.registry.get(task.task_name);
    const ctx = await TaskContext.create({
      log: this.log,
      taskID: task.task_id,
      con: this.con,
      queueName: this.queueName,
      task: task,
      claimTimeout,
      onLeaseExtended: scheduleLeaseTimers,
    });
    scheduleLeaseTimers(claimTimeout);

    try {
      if (!registration) {
        try {
          const deferSeconds = await deferClaimedRun(
            this.con,
            this.queueName,
            task,
          );
          this.log.warn(
            `claimed unknown task "${task.task_name}" (${task.task_id}); deferred run ${task.run_id} by ${deferSeconds}s`,
          );
          return;
        } catch (deferErr) {
          if (isTaskStateTerminalError(deferErr)) return;
          this.log.error(
            `failed to defer unknown task "${task.task_name}" (${task.task_id}); failing run`,
            deferErr,
          );
          try {
            await failTaskRun(this.con, this.queueName, task, deferErr);
          } catch (failErr) {
            if (isTaskStateTerminalError(failErr)) {
              return;
            }
            throw failErr;
          }
          return;
        }
      } else if (registration.queue !== this.queueName) {
        throw new Error("Misconfigured task (queue mismatch)");
      }

      const execute = async () => {
        const result = await registration.handler(task.params, ctx);
        await completeTaskRun(this.con, this.queueName, task, result);
      };

      if (this.hooks.wrapTaskExecution) {
        await this.hooks.wrapTaskExecution(ctx, execute);
      } else {
        await execute();
      }
    } catch (err) {
      if (err instanceof SuspendTask || isTaskStateTerminalError(err)) {
        // Task suspended or cancelled (sleep or await), don't complete or fail
        return;
      }
      this.log.error("[absurd] task execution failed:", err);
      try {
        await failTaskRun(this.con, this.queueName, task, err);
      } catch (failErr) {
        if (isTaskStateTerminalError(failErr)) {
          return;
        }
        throw failErr;
      }
    } finally {
      clearLeaseTimers();
    }
  }
}

const MAX_QUEUE_NAME_LENGTH = 57;
const UNKNOWN_TASK_DEFER_BASE_SECONDS = 15;
const UNKNOWN_TASK_DEFER_JITTER_SECONDS = 15;

function validateQueueName(queueName: string): string {
  if (!queueName) {
    throw new Error("Queue name must be provided");
  }
  if (Buffer.byteLength(queueName, "utf8") > MAX_QUEUE_NAME_LENGTH) {
    throw new Error(
      `Queue name "${queueName}" is too long (max ${MAX_QUEUE_NAME_LENGTH} bytes).`,
    );
  }
  return queueName;
}

function isQueryable(value: unknown): value is Queryable {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as Queryable).query === "function"
  );
}

function serializeError(err: unknown): JsonValue {
  if (err instanceof Error) {
    return {
      name: err.name,
      message: err.message,
      stack: err.stack || null,
    };
  }
  return { message: String(err) };
}

function mapTaskStateError(err: any): Error {
  if (err?.code === "AB001") {
    return new CancelledTask();
  }
  if (err?.code === "AB002") {
    return new FailedTask();
  }
  if (err?.code === "AB004") {
    return new LostClaimError();
  }
  return err;
}

function isTaskStateTerminalError(err: unknown): boolean {
  return (
    err instanceof CancelledTask ||
    err instanceof FailedTask ||
    err instanceof LostClaimError
  );
}

function awaitAnyEventStepName(eventNames: string[]): string {
  const digest = crypto
    .createHash("sha256")
    .update([...new Set(eventNames)].sort().join("\0"))
    .digest("hex");
  return `$awaitAnyEvent:${digest}`;
}

function awaitedEventFromCheckpoint<T>(
  state: JsonValue,
): AwaitedEvent<T> | null {
  const { event_name, payload } = state as {
    event_name: string | null;
    payload: T;
  };
  return event_name === null ? null : { name: event_name, payload };
}

// Only a claim acquired with a token may use the fenced overloads.
async function queryClaim(
  con: Queryable,
  task: ClaimedTask,
  sql: string,
  params: unknown[],
) {
  if (task.claim_token != null) {
    params.push(task.claim_token);
    sql = sql.slice(0, -1) + ", $" + params.length + ")";
  }
  try {
    return await con.query(sql, params);
  } catch (err) {
    throw mapTaskStateError(err);
  }
}

async function completeTaskRun(
  con: Queryable,
  queueName: string,
  task: ClaimedTask,
  result?: any,
): Promise<void> {
  await queryClaim(con, task, `SELECT absurd.complete_run($1, $2, $3)`, [
    queueName,
    task.run_id,
    JSON.stringify(result ?? null),
  ]);
}

async function failTaskRun(
  con: Queryable,
  queueName: string,
  task: ClaimedTask,
  err: unknown,
): Promise<void> {
  await queryClaim(con, task, `SELECT absurd.fail_run($1, $2, $3, $4)`, [
    queueName,
    task.run_id,
    JSON.stringify(serializeError(err)),
    null,
  ]);
}

async function deferClaimedRun(
  con: Queryable,
  queueName: string,
  task: ClaimedTask,
): Promise<number> {
  const deferSeconds =
    UNKNOWN_TASK_DEFER_BASE_SECONDS +
    deterministicJitterSeconds(task.run_id, UNKNOWN_TASK_DEFER_JITTER_SECONDS);
  await queryClaim(
    con,
    task,
    `SELECT absurd.schedule_run($1, $2, absurd.current_time() + make_interval(secs => $3))`,
    [queueName, task.run_id, deferSeconds],
  );
  return deferSeconds;
}

function deterministicJitterSeconds(
  seed: string,
  maxJitterSeconds: number,
): number {
  if (maxJitterSeconds <= 0) {
    return 0;
  }
  let hash = 2166136261;
  for (let i = 0; i < seed.length; i += 1) {
    hash ^= seed.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return Math.abs(hash) % (maxJitterSeconds + 1);
}

async function fetchTaskResultSnapshot(
  con: Queryable,
  queueName: string,
  taskID: string,
): Promise<TaskResultSnapshot | null> {
  const result = await con.query<{
    state: TaskResultState;
    result: JsonValue | null;
    failure_reason: JsonValue | null;
  }>(
    `SELECT state, result, failure_reason
     FROM absurd.get_task_result($1, $2)`,
    [queueName, taskID],
  );

  const row = result.rows[0];
  if (!row) {
    return null;
  }

  if (row.state === "completed") {
    return { state: "completed", result: row.result };
  } else if (row.state === "failed") {
    return { state: "failed", failure: row.failure_reason };
  } else if (row.state === "cancelled") {
    return { state: "cancelled" };
  }
  return {
    state: row.state,
  };
}

function isTerminalTaskState(state: TaskResultState): boolean {
  return state === "completed" || state === "failed" || state === "cancelled";
}

function normalizeTimeoutSecondsToMs(timeoutSeconds?: number): number | null {
  if (timeoutSeconds === undefined || timeoutSeconds === Infinity) {
    return null;
  }
  if (
    typeof timeoutSeconds !== "number" ||
    Number.isNaN(timeoutSeconds) ||
    timeoutSeconds < 0
  ) {
    throw new Error("timeout must be a finite non-negative number");
  }
  return Math.floor(timeoutSeconds * 1000);
}

async function awaitTaskResultWithBackoff(
  fetchSnapshot: () => Promise<TaskResultSnapshot | null>,
  taskID: string,
  timeoutSeconds?: number,
  onBeforeSleep?: () => Promise<void>,
): Promise<TaskResultSnapshot> {
  const timeoutMs = normalizeTimeoutSecondsToMs(timeoutSeconds);
  const startedAt = Date.now();
  let delayMs = 50;

  while (true) {
    const snapshot = await fetchSnapshot();
    if (snapshot === null) {
      throw new Error(`Task "${taskID}" not found`);
    }
    if (isTerminalTaskState(snapshot.state)) {
      return snapshot;
    }

    if (timeoutMs !== null) {
      const elapsed = Date.now() - startedAt;
      const remaining = timeoutMs - elapsed;
      if (remaining <= 0) {
        throw new TimeoutError(`Timed out waiting for task "${taskID}"`);
      }
      delayMs = Math.min(delayMs, remaining);
    }

    if (onBeforeSleep) {
      await onBeforeSleep();
    }

    await new Promise((resolve) => setTimeout(resolve, Math.max(0, delayMs)));
    delayMs = Math.min(delayMs * 2, 1000);
  }
}

function normalizeSpawnOptions(options: SpawnOptions): JsonObject {
  const normalized: JsonObject = {};
  if (options.headers !== undefined) {
    normalized.headers = options.headers;
  }
  if (options.maxAttempts !== undefined) {
    normalized.max_attempts = options.maxAttempts;
  }
  if (options.retryStrategy) {
    normalized.retry_strategy = serializeRetryStrategy(options.retryStrategy);
  }
  const cancellation = normalizeCancellation(options.cancellation);
  if (cancellation) {
    normalized.cancellation = cancellation;
  }
  if (options.idempotencyKey !== undefined) {
    normalized.idempotency_key = options.idempotencyKey;
  }
  return normalized;
}

function serializeRetryStrategy(strategy: RetryStrategy): JsonObject {
  const serialized: JsonObject = {
    kind: strategy.kind,
  };
  if (strategy.baseSeconds !== undefined) {
    serialized.base_seconds = strategy.baseSeconds;
  }
  if (strategy.factor !== undefined) {
    serialized.factor = strategy.factor;
  }
  if (strategy.maxSeconds !== undefined) {
    serialized.max_seconds = strategy.maxSeconds;
  }
  return serialized;
}

function normalizeCancellation(
  policy?: CancellationPolicy,
): JsonObject | undefined {
  if (!policy) {
    return undefined;
  }
  const normalized: JsonObject = {};
  if (policy.maxDuration !== undefined) {
    normalized.max_duration = policy.maxDuration;
  }
  if (policy.maxDelay !== undefined) {
    normalized.max_delay = policy.maxDelay;
  }
  return Object.keys(normalized).length > 0 ? normalized : undefined;
}
