import { useState } from "react";
import {
  Button,
  Dropdown,
  Field,
  Popover,
  SegmentedControl,
} from "@earendil-works/elanor-react";
import { ScheduleIcon } from "@/components/icons";
import {
  describeTimeRange,
  PRESETS,
  RADII,
  toLocalInput,
  type TimeParams,
} from "@/lib/timerange";

interface TimeRangePickerProps {
  value: TimeParams;
  onChange: (next: TimeParams) => void;
}

type Custom = "around" | "range";

/** Presets in one click; a custom window ("around 14:05 ± 5m", or from–to)
 * for investigating an incident. */
export function TimeRangePicker({ value, onChange }: TimeRangePickerProps) {
  const [open, setOpen] = useState(false);
  const [custom, setCustom] = useState<Custom>(
    value.time === "range" ? "range" : "around",
  );
  const [center, setCenter] = useState(
    toLocalInput(value.timeCenter ?? new Date()),
  );
  const [radius, setRadius] = useState(Number(value.timeRadius) || 15 * 60);
  const [from, setFrom] = useState(toLocalInput(value.after));
  const [to, setTo] = useState(toLocalInput(value.before));

  const presetValue =
    value.time && PRESETS.some((p) => p.key === value.time)
      ? value.time
      : value.time
        ? "custom"
        : "all";
  const items = [
    { value: "all", label: "All time" },
    ...PRESETS.map((p) => ({ value: p.key, label: p.label })),
    { value: "custom", label: "Custom…" },
  ];

  const apply = () => {
    if (custom === "around") {
      const c = new Date(center);
      if (Number.isNaN(c.getTime())) return;
      onChange({
        time: "around",
        timeCenter: c.toISOString(),
        timeRadius: String(radius),
      });
    } else {
      const a = from ? new Date(from) : undefined;
      const b = to ? new Date(to) : undefined;
      onChange({
        time: "range",
        after: a && !Number.isNaN(a.getTime()) ? a.toISOString() : undefined,
        before: b && !Number.isNaN(b.getTime()) ? b.toISOString() : undefined,
      });
    }
    setOpen(false);
  };

  return (
    <div className="time-range">
      <Dropdown.Root
        items={items}
        value={presetValue}
        onValueChange={(next: string | null) => {
          if (!next || next === "all") {
            onChange({});
          } else if (next === "custom") {
            setOpen(true);
          } else {
            onChange({ time: next });
          }
        }}
      >
        <Dropdown.Trigger density="compact">
          <ScheduleIcon size={16} aria-hidden="true" />
          <Dropdown.Prefix>Time</Dropdown.Prefix>
          <span className="dropdown-value-text">
            {describeTimeRange(value)}
          </span>
          <Dropdown.Icon />
        </Dropdown.Trigger>
        <Dropdown.Portal>
          <Dropdown.Positioner>
            <Dropdown.Popup>
              <Dropdown.List>
                {items.map((item) => (
                  <Dropdown.Item key={item.value} value={item.value}>
                    <Dropdown.ItemText>{item.label}</Dropdown.ItemText>
                    <Dropdown.ItemIndicator />
                  </Dropdown.Item>
                ))}
              </Dropdown.List>
            </Dropdown.Popup>
          </Dropdown.Positioner>
        </Dropdown.Portal>
      </Dropdown.Root>
      <Popover.Root open={open} onOpenChange={setOpen}>
        <Popover.Trigger
          render={<span className="time-range-anchor" aria-hidden="true" />}
          nativeButton={false}
        />
        <Popover.Portal>
          <Popover.Positioner align="start" sideOffset={6}>
            <Popover.Popup className="time-range-popup">
              <Popover.Title>Custom time range</Popover.Title>
              <SegmentedControl.Root
                density="compact"
                aria-label="Kind of range"
                value={[custom]}
                onValueChange={(next: Custom[]) =>
                  next[0] && setCustom(next[0])
                }
              >
                <SegmentedControl.Item value="around">
                  Around a time
                </SegmentedControl.Item>
                <SegmentedControl.Item value="range">
                  Between
                </SegmentedControl.Item>
              </SegmentedControl.Root>
              {custom === "around" ? (
                <>
                  <Field.Root>
                    <Field.Label>Time</Field.Label>
                    <Field.Control
                      type="datetime-local"
                      className="native-input"
                      value={center}
                      onChange={(e) => setCenter(e.currentTarget.value)}
                    />
                  </Field.Root>
                  <SegmentedControl.Root
                    density="compact"
                    aria-label="Window"
                    value={[String(radius)]}
                    onValueChange={(next: string[]) =>
                      next[0] && setRadius(Number(next[0]))
                    }
                  >
                    {RADII.map((r) => (
                      <SegmentedControl.Item
                        key={r.seconds}
                        value={String(r.seconds)}
                      >
                        {r.label}
                      </SegmentedControl.Item>
                    ))}
                  </SegmentedControl.Root>
                </>
              ) : (
                <>
                  <Field.Root>
                    <Field.Label>From</Field.Label>
                    <Field.Control
                      type="datetime-local"
                      className="native-input"
                      value={from}
                      onChange={(e) => setFrom(e.currentTarget.value)}
                    />
                  </Field.Root>
                  <Field.Root>
                    <Field.Label>To (empty for now)</Field.Label>
                    <Field.Control
                      type="datetime-local"
                      className="native-input"
                      value={to}
                      onChange={(e) => setTo(e.currentTarget.value)}
                    />
                  </Field.Root>
                </>
              )}
              <div className="popover-actions">
                <Popover.Close
                  render={<Button hierarchy="secondary" density="compact" />}
                >
                  Cancel
                </Popover.Close>
                <Button density="compact" onClick={apply}>
                  Apply
                </Button>
              </div>
            </Popover.Popup>
          </Popover.Positioner>
        </Popover.Portal>
      </Popover.Root>
    </div>
  );
}
