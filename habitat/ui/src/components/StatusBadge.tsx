import type { ReactNode } from "react";
import {
  BedtimeIcon,
  CancelIcon,
  CheckCircleIcon,
  ErrorIcon,
  ProgressActivityIcon,
  ScheduleIcon,
} from "@/components/icons";
import type { TaskStatus } from "@/lib/api";

const ICONS: Record<TaskStatus, ReactNode> = {
  pending: <ScheduleIcon size={14} />,
  running: <ProgressActivityIcon size={14} />,
  sleeping: <BedtimeIcon size={14} />,
  completed: <CheckCircleIcon size={14} />,
  failed: <ErrorIcon size={14} />,
  cancelled: <CancelIcon size={14} />,
};

const LABELS: Record<TaskStatus, string> = {
  pending: "Pending",
  running: "Running",
  sleeping: "Sleeping",
  completed: "Completed",
  failed: "Failed",
  cancelled: "Cancelled",
};

export function statusLabel(status: string): string {
  return LABELS[status as TaskStatus] ?? status;
}

/** A task or run state.  Each state has its own icon, so color is never the
 * only cue. */
export function StatusBadge({
  status,
  title,
}: {
  status: string;
  title?: string;
}) {
  const known = status in LABELS;
  return (
    <span
      className={`status status-${known ? status : "unknown"}`}
      title={title}
    >
      {known ? ICONS[status as TaskStatus] : null}
      <span>{statusLabel(status)}</span>
    </span>
  );
}
