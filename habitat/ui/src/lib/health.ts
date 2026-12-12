import type { QueueStats } from "@/lib/api";
import {
  formatCount,
  formatDuration,
  formatRelative,
  plural,
} from "@/lib/format";

export type HealthLevel = "ok" | "active" | "warning" | "negative";

/** Ready tasks waiting longer than this suggest that no worker is consuming. */
export const STALL_THRESHOLD_MS = 5 * 60_000;

/** Some failed attempts are normal (retries exist for a reason); a high share
 * of failures among the runs that finished recently is not. */
export const FAILURE_RATE_THRESHOLD = 0.1;

export interface Health {
  level: HealthLevel;
  summary: string;
}

/** A one-line reading of a queue's state, worst first. */
export function queueHealth(queue: QueueStats, now = Date.now()): Health {
  if (queue.error) {
    return { level: "warning", summary: queue.error };
  }
  const waitMs = queue.oldestReadyAt
    ? now - new Date(queue.oldestReadyAt).getTime()
    : 0;
  const recentFailures = queue.activity?.failed ?? 0;
  if (waitMs > STALL_THRESHOLD_MS && queue.running === 0) {
    return {
      level: "negative",
      summary: `${plural(queue.ready, "ready task")} waiting ${formatDuration(waitMs)} and nothing running`,
    };
  }
  if (waitMs > STALL_THRESHOLD_MS) {
    return {
      level: "warning",
      summary: `backlog: oldest ready task waiting ${formatDuration(waitMs)}`,
    };
  }
  const finished = recentFailures + (queue.activity?.completed ?? 0);
  if (
    recentFailures > 0 &&
    recentFailures / finished >= FAILURE_RATE_THRESHOLD
  ) {
    return {
      level: "warning",
      summary: `${Math.round((recentFailures / finished) * 100)}% of runs failed in the last hour (${formatCount(recentFailures)})`,
    };
  }
  if (queue.running > 0) {
    return {
      level: "active",
      summary: `${plural(queue.running, "task")} running`,
    };
  }
  if (queue.ready > 0) {
    return {
      level: "active",
      summary: `${plural(queue.ready, "task")} ready since ${formatRelative(queue.oldestReadyAt, now)}`,
    };
  }
  return { level: "ok", summary: "idle" };
}
