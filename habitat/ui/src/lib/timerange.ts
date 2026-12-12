/**
 * Time range selection, kept in the URL with the same parameters as earlier
 * Habitat versions:
 *
 *   time=15m|1h|6h|24h|7d        a window ending now
 *   time=around&timeCenter=…&timeRadius=<seconds>
 *   time=range&after=…&before=…  (either end may be open)
 */
export interface TimeParams {
  time?: string;
  timeCenter?: string;
  timeRadius?: string;
  after?: string;
  before?: string;
}

export const TIME_KEYS = [
  "time",
  "timeCenter",
  "timeRadius",
  "after",
  "before",
] as const;

export const PRESETS = [
  { key: "15m", label: "Last 15 minutes", seconds: 15 * 60 },
  { key: "1h", label: "Last hour", seconds: 60 * 60 },
  { key: "6h", label: "Last 6 hours", seconds: 6 * 60 * 60 },
  { key: "24h", label: "Last 24 hours", seconds: 24 * 60 * 60 },
  { key: "7d", label: "Last 7 days", seconds: 7 * 24 * 60 * 60 },
] as const;

export const RADII = [
  { seconds: 60, label: "± 1m" },
  { seconds: 5 * 60, label: "± 5m" },
  { seconds: 15 * 60, label: "± 15m" },
  { seconds: 60 * 60, label: "± 1h" },
] as const;

function iso(date: Date): string | undefined {
  return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
}

/** The concrete bounds to query.  Relative presets are resolved against now,
 * at fetch time, so that a refresh slides the window forward. */
export function resolveTimeRange(
  p: TimeParams,
  now = Date.now(),
): { after?: string; before?: string } {
  const preset = PRESETS.find((x) => x.key === p.time);
  if (preset) {
    return { after: iso(new Date(now - preset.seconds * 1000)) };
  }
  if (p.time === "around" && p.timeCenter) {
    const center = new Date(p.timeCenter).getTime();
    const radius = (Number(p.timeRadius) || 15 * 60) * 1000;
    if (Number.isNaN(center)) return {};
    return {
      after: iso(new Date(center - radius)),
      before: iso(new Date(center + radius)),
    };
  }
  if (p.time === "range") {
    return {
      after: p.after ? iso(new Date(p.after)) : undefined,
      before: p.before ? iso(new Date(p.before)) : undefined,
    };
  }
  return {};
}

export function isTimeFiltered(p: TimeParams): boolean {
  return Boolean(p.time);
}

/** A datetime-local input value for a date, in local time. */
export function toLocalInput(value: string | Date | undefined): string {
  if (!value) return "";
  const d = value instanceof Date ? value : new Date(value);
  if (Number.isNaN(d.getTime())) return "";
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function shortDate(value: string | undefined): string {
  if (!value) return "…";
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) return "?";
  return d.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
  });
}

export function describeTimeRange(p: TimeParams): string {
  const preset = PRESETS.find((x) => x.key === p.time);
  if (preset) return preset.label;
  if (p.time === "around") {
    const radius = RADII.find((r) => r.seconds === Number(p.timeRadius));
    return `${shortDate(p.timeCenter)} ${radius?.label ?? ""}`.trim();
  }
  if (p.time === "range") {
    return `${shortDate(p.after)} → ${p.before ? shortDate(p.before) : "now"}`;
  }
  return "All time";
}
