import { describe, test, expect, beforeAll, afterEach } from "./testlib.ts";
import { createTestAbsurd, randomName, type TestContext } from "./setup.ts";
import type { Absurd } from "../src/index.ts";

describe("Retry and cancellation", () => {
  let ctx: TestContext;
  let absurd: Absurd;

  beforeAll(async () => {
    ctx = await createTestAbsurd(randomName("retry_queue"));
    absurd = ctx.absurd;
  });

  afterEach(async () => {
    await ctx.cleanupTasks();
    await ctx.setFakeNow(null);
  });

  test("fail run without strategy requeues immediately", async () => {
    let attempts = 0;

    absurd.registerTask(
      { name: "no-strategy", defaultMaxAttempts: 3 },
      async () => {
        attempts++;
        if (attempts < 2) {
          throw new Error("boom");
        }
        return { attempts };
      },
    );

    const { taskID } = await absurd.spawn("no-strategy", { payload: 1 });

    // First attempt fails
    await absurd.workBatch("worker1", 60, 1);
    expect((await ctx.getTask(taskID))?.state).toBe("pending");
    expect((await ctx.getTask(taskID))?.attempts).toBe(2);

    // Second attempt succeeds
    await absurd.workBatch("worker1", 60, 1);
    expect(await ctx.getTask(taskID)).toMatchObject({
      state: "completed",
      attempts: 2,
      completed_payload: { attempts: 2 },
    });
  });

  test("task context exposes claim metadata across retries", async () => {
    const seen: Array<{
      taskID: string;
      runID: string;
      taskName: string;
      queueName: string;
      attempt: number;
    }> = [];

    absurd.registerTask(
      { name: "claim-metadata", defaultMaxAttempts: 2 },
      async (_params, taskCtx) => {
        seen.push({
          taskID: taskCtx.taskID,
          runID: taskCtx.runID,
          taskName: taskCtx.taskName,
          queueName: taskCtx.queueName,
          attempt: taskCtx.attempt,
        });
        if (taskCtx.attempt < 2) {
          throw new Error("first attempt fails");
        }
        return { attempt: taskCtx.attempt };
      },
    );

    const { taskID, runID } = await absurd.spawn("claim-metadata", {});

    await absurd.workBatch("worker1", 60, 1);
    await absurd.workBatch("worker1", 60, 1);

    const runs = await ctx.getRuns(taskID);
    expect(runs).toHaveLength(2);
    expect(seen).toEqual(
      runs.map((run) => ({
        taskID,
        runID: run.run_id,
        taskName: "claim-metadata",
        queueName: ctx.queueName,
        attempt: run.attempt,
      })),
    );
    expect(seen.map((entry) => entry.attempt)).toEqual([1, 2]);
    expect(seen[0].runID).toBe(runID);
    expect(seen[1].runID).not.toBe(runID);
    expect(await ctx.getTask(taskID)).toMatchObject({
      state: "completed",
      completed_payload: { attempt: 2 },
    });
  });

  test("exponential backoff retry strategy", async () => {
    const baseTime = new Date("2024-05-01T10:00:00Z");
    await ctx.setFakeNow(baseTime);

    let attempts = 0;

    absurd.registerTask({ name: "exp-backoff" }, async () => {
      attempts++;
      if (attempts < 3) {
        throw new Error(`fail-${attempts}`);
      }
      return { success: true };
    });

    const { taskID } = await absurd.spawn("exp-backoff", undefined, {
      maxAttempts: 3,
      retryStrategy: { kind: "exponential", baseSeconds: 40, factor: 2 },
    });

    // First attempt - fails, schedules retry with 40s backoff
    await absurd.workBatch("worker1", 60, 1);
    let task = await ctx.getTask(taskID);
    expect(task?.state).toBe("sleeping");
    expect(task?.attempts).toBe(2);

    // Advance time past first backoff (40 seconds)
    await ctx.setFakeNow(new Date(baseTime.getTime() + 40 * 1000));

    // Second attempt - fails again with 80s backoff (40 * 2)
    await absurd.workBatch("worker1", 60, 1);
    task = await ctx.getTask(taskID);
    expect(task?.state).toBe("sleeping");
    expect(task?.attempts).toBe(3);

    // Advance time past second backoff (80 seconds from second failure)
    await ctx.setFakeNow(new Date(baseTime.getTime() + 40 * 1000 + 80 * 1000));

    // Third attempt - succeeds
    await absurd.workBatch("worker1", 60, 1);
    expect(await ctx.getTask(taskID)).toMatchObject({
      state: "completed",
      attempts: 3,
      completed_payload: { success: true },
    });
  });

  test("fixed backoff retry strategy", async () => {
    const baseTime = new Date("2024-05-01T11:00:00Z");
    await ctx.setFakeNow(baseTime);

    let attempts = 0;

    absurd.registerTask({ name: "fixed-backoff" }, async () => {
      attempts++;
      if (attempts < 2) {
        throw new Error("first-fail");
      }
      return { attempts };
    });

    const { taskID } = await absurd.spawn("fixed-backoff", undefined, {
      maxAttempts: 2,
      retryStrategy: { kind: "fixed", baseSeconds: 10 },
    });

    // First attempt fails
    await absurd.workBatch("worker1", 60, 1);
    expect((await ctx.getTask(taskID))?.state).toBe("sleeping");

    // Advance time past fixed backoff (10 seconds)
    await ctx.setFakeNow(new Date(baseTime.getTime() + 10 * 1000));

    // Second attempt succeeds
    await absurd.workBatch("worker1", 60, 1);
    expect(await ctx.getTask(taskID)).toMatchObject({
      state: "completed",
      attempts: 2,
    });
  });

  test("task fails permanently after max attempts exhausted", async () => {
    absurd.registerTask(
      { name: "always-fail", defaultMaxAttempts: 2 },
      async () => {
        throw new Error("always fails");
      },
    );

    const { taskID } = await absurd.spawn("always-fail", undefined);

    // Attempt 1
    await absurd.workBatch("worker1", 60, 1);
    expect((await ctx.getTask(taskID))?.state).toBe("pending");

    // Attempt 2 (final)
    await absurd.workBatch("worker1", 60, 1);
    expect(await ctx.getTask(taskID)).toMatchObject({
      state: "failed",
      attempts: 2,
    });
  });

  test("retryTask defaults to one additional attempt", async () => {
    absurd.registerTask(
      { name: "retry-default", defaultMaxAttempts: 1 },
      async () => {
        throw new Error("always fails");
      },
    );

    const spawned = await absurd.spawn("retry-default", { payload: 1 });
    await absurd.workBatch("worker1", 60, 1);

    expect((await ctx.getTask(spawned.taskID))?.state).toBe("failed");
    expect((await ctx.getTask(spawned.taskID))?.attempts).toBe(1);

    const retried = await absurd.retryTask(spawned.taskID);

    expect(retried.taskID).toBe(spawned.taskID);
    expect(retried.created).toBe(false);
    expect(retried.attempt).toBe(2);

    expect((await ctx.getTask(spawned.taskID))?.state).toBe("pending");
    expect((await ctx.getTask(spawned.taskID))?.attempts).toBe(2);
  });

  test("retryTask can spawn a fresh task from original inputs", async () => {
    absurd.registerTask(
      { name: "retry-spawn-new", defaultMaxAttempts: 1 },
      async (_params, taskCtx) => {
        await taskCtx.step("step-1", async () => ({ ok: true }));
        throw new Error("boom");
      },
    );

    const spawned = await absurd.spawn("retry-spawn-new", { payload: 1 });
    await absurd.workBatch("worker1", 60, 1);

    const retried = await absurd.retryTask(spawned.taskID, {
      spawnNewTask: true,
    });

    expect(retried.created).toBe(true);
    expect(retried.attempt).toBe(1);
    expect(retried.taskID).not.toBe(spawned.taskID);

    expect((await ctx.getTask(spawned.taskID))?.state).toBe("failed");
    expect((await ctx.getTask(retried.taskID))?.state).toBe("pending");
  });

  test("cancellation by max duration", async () => {
    const baseTime = new Date("2024-05-01T09:00:00Z");
    await ctx.setFakeNow(baseTime);

    absurd.registerTask({ name: "duration-cancel" }, async () => {
      throw new Error("always fails");
    });

    const { taskID } = await absurd.spawn("duration-cancel", undefined, {
      maxAttempts: 4,
      retryStrategy: { kind: "fixed", baseSeconds: 30 },
      cancellation: { maxDuration: 90 },
    });

    await absurd.workBatch("worker1", 60, 1);

    await ctx.setFakeNow(new Date(baseTime.getTime() + 91 * 1000));
    await absurd.workBatch("worker1", 60, 1);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("cancelled");
    expect(task?.cancelled_at).not.toBeNull();

    const runs = await ctx.getRuns(taskID);
    expect(runs.length).toBe(2);
    expect(runs[1].state).toBe("cancelled");
  });

  test("cancellation by max delay", async () => {
    const baseTime = new Date("2024-05-01T08:00:00Z");
    await ctx.setFakeNow(baseTime);

    absurd.registerTask({ name: "delay-cancel" }, async () => {
      return { done: true };
    });

    const { taskID } = await absurd.spawn("delay-cancel", undefined, {
      cancellation: { maxDelay: 60 },
    });

    await ctx.setFakeNow(new Date(baseTime.getTime() + 61 * 1000));
    await absurd.workBatch("worker1", 60, 1);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("cancelled");
    expect(task?.cancelled_at).not.toBeNull();
  });

  test("manual cancel pending task", async () => {
    absurd.registerTask({ name: "pending-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("pending-cancel", { data: 1 });
    expect((await ctx.getTask(taskID))?.state).toBe("pending");

    await absurd.cancelTask(taskID);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("cancelled");
    expect(task?.cancelled_at).not.toBeNull();

    const claims = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claims).toHaveLength(0);
  });

  test("manual cancel running task", async () => {
    absurd.registerTask({ name: "running-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("running-cancel", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claim.task_id).toBe(taskID);

    await absurd.cancelTask(taskID);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("cancelled");
    expect(task?.cancelled_at).not.toBeNull();
  });

  test("executeTask swallows AB002 from heartbeat on failed run", async () => {
    absurd.registerTask(
      { name: "failed-heartbeat" },
      async (_params, taskCtx) => {
        await taskCtx.heartbeat(30);
        return { ok: true };
      },
    );

    const { runID } = await absurd.spawn("failed-heartbeat", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claim.run_id).toBe(runID);

    await ctx.pool.query(`SELECT absurd.fail_run($1, $2, $3, $4, $5)`, [
      ctx.queueName,
      claim.run_id,
      JSON.stringify({ name: "$ClaimTimeout", message: "timeout" }),
      null,
      claim.claim_token,
    ]);

    await absurd.executeTask(claim, 60);

    const staleRun = await ctx.getRun(claim.run_id);
    expect(staleRun?.state).toBe("failed");
  });

  test("executeTask swallows AB002 from checkpoint writes on failed run", async () => {
    absurd.registerTask(
      { name: "failed-checkpoint" },
      async (_params, taskCtx) => {
        await taskCtx.step("persist", async () => ({ value: 1 }));
        return { ok: true };
      },
    );

    const { taskID, runID } = await absurd.spawn("failed-checkpoint", {
      data: 1,
    });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claim.run_id).toBe(runID);

    await ctx.pool.query(`SELECT absurd.fail_run($1, $2, $3, $4, $5)`, [
      ctx.queueName,
      claim.run_id,
      JSON.stringify({ name: "$ClaimTimeout", message: "timeout" }),
      null,
      claim.claim_token,
    ]);

    await absurd.executeTask(claim, 60);

    const staleRun = await ctx.getRun(claim.run_id);
    expect(staleRun?.state).toBe("failed");

    const checkpoints = await ctx.pool.query(
      `SELECT 1 FROM absurd.c_${ctx.queueName} WHERE task_id = $1 AND checkpoint_name = $2`,
      [taskID, "persist"],
    );
    expect(checkpoints.rows).toHaveLength(0);
  });

  test("executeTask swallows AB002 from complete_run on failed run", async () => {
    absurd.registerTask({ name: "failed-complete" }, async () => {
      return { ok: true };
    });

    const { runID } = await absurd.spawn("failed-complete", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claim.run_id).toBe(runID);

    await ctx.pool.query(`SELECT absurd.fail_run($1, $2, $3, $4, $5)`, [
      ctx.queueName,
      claim.run_id,
      JSON.stringify({ name: "$ClaimTimeout", message: "timeout" }),
      null,
      claim.claim_token,
    ]);

    await absurd.executeTask(claim, 60);

    const staleRun = await ctx.getRun(claim.run_id);
    expect(staleRun?.state).toBe("failed");
  });

  test("executeTask swallows AB001 when fail_run hits cancelled run", async () => {
    absurd.registerTask({ name: "cancelled-fail" }, async () => {
      throw new Error("boom");
    });

    const { taskID, runID } = await absurd.spawn("cancelled-fail", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });
    expect(claim.run_id).toBe(runID);

    await absurd.cancelTask(taskID);
    await absurd.executeTask(claim, 60);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("cancelled");
  });

  test("cancel blocks checkpoint writes", async () => {
    absurd.registerTask({ name: "checkpoint-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("checkpoint-cancel", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });

    await absurd.cancelTask(taskID);

    await expect(
      ctx.pool.query(
        `SELECT absurd.set_task_checkpoint_state($1, $2, $3, $4, $5, $6)`,
        [
          ctx.queueName,
          taskID,
          "step-1",
          JSON.stringify({ result: "value" }),
          claim.run_id,
          60,
        ],
      ),
    ).rejects.toHaveProperty("code", "AB001");
  });

  test("cancel blocks awaitEvent registrations", async () => {
    absurd.registerTask({ name: "await-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("await-cancel", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });

    await absurd.cancelTask(taskID);

    await expect(
      ctx.pool.query(`SELECT absurd.await_event($1, $2, $3, $4, $5, $6)`, [
        ctx.queueName,
        taskID,
        claim.run_id,
        "wait-step",
        "some-event",
        null,
      ]),
    ).rejects.toHaveProperty("code", "AB001");
  });

  test("cancel blocks extendClaim", async () => {
    absurd.registerTask({ name: "extend-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("extend-cancel", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });

    await absurd.cancelTask(taskID);

    await expect(
      ctx.pool.query(`SELECT absurd.extend_claim($1, $2, $3)`, [
        ctx.queueName,
        claim.run_id,
        30,
      ]),
    ).rejects.toHaveProperty("code", "AB001");
  });

  test("cancel is idempotent", async () => {
    absurd.registerTask({ name: "idempotent-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("idempotent-cancel", { data: 1 });
    await absurd.cancelTask(taskID);
    const first = await ctx.getTask(taskID);
    expect(first?.cancelled_at).not.toBeNull();

    await absurd.cancelTask(taskID);
    const second = await ctx.getTask(taskID);
    expect(second?.cancelled_at?.getTime()).toBe(
      first?.cancelled_at?.getTime(),
    );
  });

  test("cancelling completed task is a no-op", async () => {
    absurd.registerTask({ name: "complete-cancel" }, async () => {
      return { status: "done" };
    });

    const { taskID } = await absurd.spawn("complete-cancel", { data: 1 });
    await absurd.workBatch("worker-1", 60, 1);

    await absurd.cancelTask(taskID);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("completed");
    expect(task?.cancelled_at).toBeNull();
  });

  test("cancelling failed task is a no-op", async () => {
    absurd.registerTask(
      { name: "failed-cancel", defaultMaxAttempts: 1 },
      async () => {
        throw new Error("boom");
      },
    );

    const { taskID } = await absurd.spawn("failed-cancel", { data: 1 });
    await absurd.workBatch("worker-1", 60, 1);

    await absurd.cancelTask(taskID);

    const task = await ctx.getTask(taskID);
    expect(task?.state).toBe("failed");
    expect(task?.cancelled_at).toBeNull();
  });

  test("cancel sleeping task transitions run to cancelled", async () => {
    const eventName = randomName("sleep-event");
    absurd.registerTask({ name: "sleep-cancel" }, async () => {
      return { ok: true };
    });

    const { taskID } = await absurd.spawn("sleep-cancel", { data: 1 });
    const [claim] = await absurd.claimTasks({
      workerId: "worker-1",
      claimTimeout: 60,
    });

    await ctx.pool.query(`SELECT absurd.await_event($1, $2, $3, $4, $5, $6, $7)`, [
      ctx.queueName,
      taskID,
      claim.run_id,
      "wait-step",
      eventName,
      300,
      claim.claim_token,
    ]);

    const sleepingTask = await ctx.getTask(taskID);
    expect(sleepingTask?.state).toBe("sleeping");

    await absurd.cancelTask(taskID);

    const cancelledTask = await ctx.getTask(taskID);
    expect(cancelledTask?.state).toBe("cancelled");
    const run = await ctx.getRun(claim.run_id);
    expect(run?.state).toBe("cancelled");
  });

  test("cancel non-existent task errors", async () => {
    await expect(
      absurd.cancelTask("019a32d3-8425-7ae2-a5af-2f17a6707666"),
    ).rejects.toThrow(/not found/i);
  });
});
