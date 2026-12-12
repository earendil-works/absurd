import { useQuery } from "@tanstack/react-query";
import { Dropdown, SearchableDropdown } from "@earendil-works/elanor-react";
import { api, TASK_STATUSES } from "@/lib/api";
import { statusLabel } from "@/components/StatusBadge";

interface Option {
  value: string;
  label: string;
}

interface FilterProps {
  label: string;
  value: string | undefined;
  options: Option[];
  onChange: (value: string | undefined) => void;
}

/** A filter dropdown with a Clear button; searchable once the list is long. */
export function FilterDropdown({
  label,
  value,
  options,
  onChange,
}: FilterProps) {
  // Keep a value that is not in the options (e.g. from a shared URL) visible.
  const all =
    value && !options.some((o) => o.value === value)
      ? [...options, { value, label: value }]
      : options;

  if (all.length > 10) {
    return (
      <SearchableDropdown.Root
        items={all}
        value={all.find((o) => o.value === value) ?? null}
        onValueChange={(next: Option | null) => onChange(next?.value)}
        itemToStringLabel={(item: Option) => item.label}
        isItemEqualToValue={(a: Option, b: Option) => a.value === b.value}
      >
        <SearchableDropdown.Control>
          <SearchableDropdown.Trigger density="compact">
            <SearchableDropdown.Prefix>{label}</SearchableDropdown.Prefix>
            <span className="dropdown-value-text">
              <SearchableDropdown.Value placeholder="All" />
            </span>
            <SearchableDropdown.Icon />
          </SearchableDropdown.Trigger>
          <SearchableDropdown.Clear aria-label={`Clear ${label} filter`} />
        </SearchableDropdown.Control>
        <SearchableDropdown.Portal>
          <SearchableDropdown.Positioner>
            <SearchableDropdown.Popup
              aria-label={`Choose ${label.toLowerCase()}`}
            >
              <SearchableDropdown.InputGroup>
                <SearchableDropdown.Input
                  aria-label={`Search ${label.toLowerCase()}`}
                  placeholder={`Search ${label.toLowerCase()}`}
                />
              </SearchableDropdown.InputGroup>
              <SearchableDropdown.Empty>No matches.</SearchableDropdown.Empty>
              <SearchableDropdown.List>
                {(item: Option) => (
                  <SearchableDropdown.Item key={item.value} value={item}>
                    {item.label}
                    <SearchableDropdown.ItemIndicator />
                  </SearchableDropdown.Item>
                )}
              </SearchableDropdown.List>
            </SearchableDropdown.Popup>
          </SearchableDropdown.Positioner>
        </SearchableDropdown.Portal>
      </SearchableDropdown.Root>
    );
  }

  return (
    <Dropdown.Root
      items={all}
      value={value ?? null}
      onValueChange={(next: string | null) => onChange(next ?? undefined)}
    >
      <Dropdown.Control>
        <Dropdown.Trigger density="compact">
          <Dropdown.Prefix>{label}</Dropdown.Prefix>
          <Dropdown.Value placeholder="All" />
          <Dropdown.Icon />
        </Dropdown.Trigger>
        <Dropdown.Clear aria-label={`Clear ${label} filter`} />
      </Dropdown.Control>
      <Dropdown.Portal>
        <Dropdown.Positioner>
          <Dropdown.Popup>
            <Dropdown.List>
              {all.map((option) => (
                <Dropdown.Item key={option.value} value={option.value}>
                  <Dropdown.ItemText>{option.label}</Dropdown.ItemText>
                  <Dropdown.ItemIndicator />
                </Dropdown.Item>
              ))}
            </Dropdown.List>
          </Dropdown.Popup>
        </Dropdown.Positioner>
      </Dropdown.Portal>
    </Dropdown.Root>
  );
}

export function QueueFilter({
  value,
  onChange,
}: {
  value?: string;
  onChange: (v?: string) => void;
}) {
  const queues = useQuery({
    queryKey: ["queues"],
    queryFn: ({ signal }) => api.queues(signal),
  });
  const options = (queues.data?.queues ?? []).map((q) => ({
    value: q.queueName,
    label: q.queueName,
  }));
  return (
    <FilterDropdown
      label="Queue"
      value={value}
      options={options}
      onChange={onChange}
    />
  );
}

export function StatusFilter({
  value,
  onChange,
}: {
  value?: string;
  onChange: (v?: string) => void;
}) {
  const options = TASK_STATUSES.map((s) => ({
    value: s,
    label: statusLabel(s),
  }));
  return (
    <FilterDropdown
      label="Status"
      value={value}
      options={options}
      onChange={onChange}
    />
  );
}

export function TaskNameFilter({
  queue,
  value,
  onChange,
}: {
  queue?: string;
  value?: string;
  onChange: (v?: string) => void;
}) {
  const names = useQuery({
    queryKey: ["task-names", queue ?? ""],
    queryFn: ({ signal }) => api.taskNames(queue, signal),
    staleTime: 60_000,
  });
  const options = (names.data?.names ?? []).map((n) => ({
    value: n,
    label: n,
  }));
  return (
    <FilterDropdown
      label="Task"
      value={value}
      options={options}
      onChange={onChange}
    />
  );
}
