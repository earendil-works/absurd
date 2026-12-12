import { Tooltip } from "@earendil-works/elanor-react";
import { useNow } from "@/lib/hooks";
import {
  formatLocal,
  formatRelative,
  formatUTC,
  parseTime,
  type TimeInput,
} from "@/lib/format";

interface TimeProps {
  value: TimeInput;
  /** relative: "3m ago" (the default); absolute: the UTC timestamp. */
  mode?: "relative" | "absolute";
  fallback?: string;
  className?: string;
}

/** A timestamp with the exact UTC and local time in a tooltip. */
export function Time({
  value,
  mode = "relative",
  fallback = "—",
  className,
}: TimeProps) {
  const now = useNow();
  const date = parseTime(value);
  if (!date) return <span className={className}>{fallback}</span>;
  const text =
    mode === "relative" ? formatRelative(date, now) : formatUTC(date);
  return (
    <Tooltip.Root>
      <Tooltip.Trigger
        render={
          <time
            dateTime={date.toISOString()}
            tabIndex={0}
            className={`time ${className ?? ""}`}
          />
        }
      >
        {text}
      </Tooltip.Trigger>
      <Tooltip.Portal>
        <Tooltip.Positioner>
          <Tooltip.Popup>
            <span className="time-tip">
              <span>{formatUTC(date, true)}</span>
              <span>{formatLocal(date)}</span>
              {mode === "absolute" ? (
                <span>{formatRelative(date, now)}</span>
              ) : null}
            </span>
          </Tooltip.Popup>
        </Tooltip.Positioner>
      </Tooltip.Portal>
    </Tooltip.Root>
  );
}
