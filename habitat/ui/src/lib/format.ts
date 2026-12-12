export type TimeInput = string | number | Date | null | undefined;

export function parseTime(value: TimeInput): Date | null {
  if (value === null || value === undefined || value === "") return null;
  const date = value instanceof Date ? value : new Date(value);
  return Number.isNaN(date.getTime()) ? null : date;
}

const UNITS = [
  { label: "d", size: 86_400 },
  { label: "h", size: 3_600 },
  { label: "m", size: 60 },
  { label: "s", size: 1 },
] as const;

/** "3m ago", "in 2h", "just now". */
export function formatRelative(value: TimeInput, now = Date.now()): string {
  const date = parseTime(value);
  if (!date) return "—";
  const diff = date.getTime() - now;
  const seconds = Math.floor(Math.abs(diff) / 1000);
  if (seconds < 5) return "just now";
  for (const unit of UNITS) {
    if (seconds >= unit.size) {
      const token = `${Math.floor(seconds / unit.size)}${unit.label}`;
      return diff > 0 ? `in ${token}` : `${token} ago`;
    }
  }
  return "just now";
}

/** "2h 14m", "850ms", "3.2s": the largest unit and the one after it. */
export function formatDuration(ms: number | null | undefined): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return "—";
  if (ms < 0) ms = 0;
  if (ms < 1000) return `${Math.round(ms)}ms`;
  if (ms < 10_000) return `${(ms / 1000).toFixed(1)}s`;
  const seconds = Math.floor(ms / 1000);
  const i = UNITS.findIndex((unit) => seconds >= unit.size);
  const major = UNITS[i];
  const minor = UNITS[i + 1];
  const first = Math.floor(seconds / major.size);
  const second = minor ? Math.floor((seconds % major.size) / minor.size) : 0;
  return second
    ? `${first}${major.label} ${second}${minor.label}`
    : `${first}${major.label}`;
}

export function durationBetween(
  start: TimeInput,
  end: TimeInput,
): number | null {
  const a = parseTime(start);
  const b = parseTime(end);
  if (!a || !b) return null;
  return b.getTime() - a.getTime();
}

const pad = (n: number, width = 2) => String(n).padStart(width, "0");

export function formatUTC(value: TimeInput, withMillis = false): string {
  const d = parseTime(value);
  if (!d) return "—";
  const base = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}:${pad(d.getUTCSeconds())}`;
  return `${base}${withMillis ? `.${pad(d.getUTCMilliseconds(), 3)}` : ""} UTC`;
}

export function formatLocal(value: TimeInput): string {
  const d = parseTime(value);
  if (!d) return "—";
  const offset = -d.getTimezoneOffset();
  const sign = offset >= 0 ? "+" : "-";
  const abs = Math.abs(offset);
  const tz = `UTC${sign}${Math.floor(abs / 60)}${abs % 60 ? `:${pad(abs % 60)}` : ""}`;
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())} (${tz})`;
}

/** Short local time for axis labels, such as "14:05". */
export function formatClock(value: TimeInput): string {
  const d = parseTime(value);
  if (!d) return "";
  return `${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

const compact = new Intl.NumberFormat(undefined, {
  notation: "compact",
  maximumFractionDigits: 1,
});
const full = new Intl.NumberFormat();

export function formatCount(value: number | null | undefined): string {
  if (value === null || value === undefined) return "—";
  return full.format(value);
}

export function formatCompact(value: number | null | undefined): string {
  if (value === null || value === undefined) return "—";
  return value < 10_000 ? full.format(value) : compact.format(value);
}

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  const units = ["KB", "MB", "GB", "TB"];
  let value = bytes / 1024;
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit += 1;
  }
  return `${value.toFixed(value < 10 ? 1 : 0)} ${units[unit]}`;
}

/** The trailing, random part of a UUIDv7.  Its leading part is a timestamp,
 * so IDs created close together share it, which makes it useless to tell
 * them apart at a glance. */
export function shortId(id: string): string {
  return id.slice(-8);
}

export function plural(count: number, one: string, many = `${one}s`): string {
  return `${formatCount(count)} ${count === 1 ? one : many}`;
}

/** How long a run took, or has been running. */
export function runDuration(
  run: {
    status: string;
    startedAt?: string;
    completedAt?: string;
    failedAt?: string;
  },
  now: number,
): string {
  if (!run.startedAt) return "—";
  const end =
    run.completedAt ??
    run.failedAt ??
    (run.status === "running" ? now : undefined);
  if (end === undefined) return "—";
  return formatDuration(durationBetween(run.startedAt, end));
}
