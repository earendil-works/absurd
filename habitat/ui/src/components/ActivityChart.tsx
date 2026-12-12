import type { Activity } from "@/lib/api";
import { formatClock, formatCompact, formatCount } from "@/lib/format";

const SERIES = [
  { key: "completed", label: "Completed", className: "series-completed" },
  { key: "failed", label: "Failed", className: "series-failed" },
  { key: "cancelled", label: "Cancelled", className: "series-cancelled" },
  { key: "active", label: "In progress", className: "series-active" },
] as const;

interface ActivityChartProps {
  activity: Activity;
  /** A sparkline without legend and axis, for table rows. */
  compact?: boolean;
  label: string;
}

/** Runs started per time bucket, stacked by their current state. */
export function ActivityChart({
  activity,
  compact = false,
  label,
}: ActivityChartProps) {
  const buckets = activity.buckets;
  const totals = buckets.map(
    (b) => b.completed + b.failed + b.cancelled + b.active,
  );
  const max = Math.max(1, ...totals);
  const width = buckets.length * 10;
  const height = compact ? 24 : 96;
  const bucketMinutes = Math.round(activity.bucketSeconds / 60);
  const summary = `${label}: ${activity.sampled ? "about " : ""}${formatCount(activity.created)} runs started, ${formatCount(activity.completed)} completed, ${formatCount(activity.failed)} failed`;

  const chart = (
    <svg
      className="activity-svg"
      viewBox={`0 0 ${width} ${height}`}
      preserveAspectRatio="none"
      role="img"
      aria-label={summary}
      style={{ blockSize: compact ? "1.5rem" : "6rem" }}
    >
      {buckets.map((bucket, i) => {
        let y = height;
        const approx = bucket.estimated ? "≈ " : "";
        const bucketLabel = `${formatClock(bucket.start)}, ${bucketMinutes} min: ${approx}${formatCount(totals[i])} runs (${approx}${formatCount(bucket.completed)} completed, ${approx}${formatCount(bucket.failed)} failed)${bucket.estimated ? ", estimated from a sample" : ""}`;
        return (
          <g
            key={bucket.start}
            className={bucket.estimated ? "bucket-estimated" : undefined}
          >
            <title>{bucketLabel}</title>
            {/* Invisible full-height target, so empty buckets have a tooltip too. */}
            <rect
              x={i * 10}
              y={0}
              width={10}
              height={height}
              className="activity-hit"
            />
            {totals[i] === 0 ? (
              <rect
                x={i * 10 + 1}
                y={height - 1}
                width={8}
                height={1}
                className="series-empty"
              />
            ) : (
              SERIES.map((series) => {
                const value = bucket[series.key];
                if (!value) return null;
                const h = Math.max(1, (value / max) * (height - 2));
                y -= h;
                return (
                  <rect
                    key={series.key}
                    x={i * 10 + 1}
                    y={y}
                    width={8}
                    height={h}
                    className={series.className}
                  />
                );
              })
            )}
          </g>
        );
      })}
    </svg>
  );

  if (compact) {
    return <div className="activity activity-compact">{chart}</div>;
  }

  const first = buckets[0]?.start;
  const middle = buckets[Math.floor(buckets.length / 2)]?.start;
  return (
    <figure className="activity">
      {chart}
      <div className="activity-axis" aria-hidden="true">
        <span>{formatClock(first)}</span>
        <span>{formatClock(middle)}</span>
        <span>now</span>
      </div>
      <figcaption className="activity-legend">
        {SERIES.map((series) => {
          const total = buckets.reduce((sum, b) => sum + b[series.key], 0);
          return (
            <span key={series.key} className="legend-item">
              <span
                className={`legend-swatch ${series.className}`}
                aria-hidden="true"
              />
              {series.label} <b>{formatCompact(total)}</b>
            </span>
          );
        })}
        {activity.sampled ? (
          <span
            className="legend-note"
            title="Periods with too many runs to count quickly are extrapolated from a sample of their runs."
          >
            Lighter bars are estimates
          </span>
        ) : null}
      </figcaption>
    </figure>
  );
}
