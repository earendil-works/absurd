import { Fragment, useEffect, useRef, useState, type MouseEvent } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { useLocation } from "react-router";
import {
  IconButton,
  PageHeader,
  Search,
  SearchAndFilterBar,
  SelectionControlAndLabel,
  SkeletonText,
  Switch,
  Table,
  Tooltip,
} from "@earendil-works/elanor-react";

import {
  CloseIcon,
  FilterAltIcon,
  KeyboardArrowRightIcon,
  OpenInNewIcon,
} from "@/components/icons";
import { Empty, ErrorNotice, Stale } from "@/components/Feedback";
import {
  QueueFilter,
  StatusFilter,
  TaskNameFilter,
} from "@/components/Filters";
import { IdText } from "@/components/Ids";
import { JsonView } from "@/components/JsonView";
import { CursorPager } from "@/components/Pager";
import {
  pathWithQuery,
  RouterButtonLink,
  RouterLink,
  useLinkProps,
} from "@/components/RouterLink";
import { StatusBadge, statusLabel } from "@/components/StatusBadge";
import { Time } from "@/components/Time";
import { TimeRangePicker } from "@/components/TimeRangePicker";
import { api, type RunSummary, type TaskListQuery } from "@/lib/api";
import { formatRelative, plural, runDuration } from "@/lib/format";
import { Highlight } from "@/components/Highlight";
import {
  useDebounced,
  useNow,
  useRefreshInterval,
  useUrlState,
} from "@/lib/hooks";
import { resolveTimeRange, TIME_KEYS, type TimeParams } from "@/lib/timerange";

const KEYS = [
  "q",
  "search",
  "queue",
  "status",
  "failedRunScope",
  "taskName",
  "cursor",
  "direction",
  ...TIME_KEYS,
] as const;

const PAGE_SIZE = 50;

export default function Tasks() {
  const [params, update] = useUrlState(KEYS);
  // `search` is what earlier Habitat versions called the query.
  const q = params.q ?? params.search ?? "";
  const timeParams: TimeParams = {
    time: params.time,
    timeCenter: params.timeCenter,
    timeRadius: params.timeRadius,
    after: params.after,
    before: params.before,
  };
  const terminalOnly =
    params.status === "failed" && params.failedRunScope !== "all";

  const [searchInput, setSearchInput] = useState(q);
  const debounced = useDebounced(searchInput, 400);
  useEffect(() => setSearchInput(q), [q]);
  useEffect(() => {
    if (debounced.trim() !== q.trim())
      update({ q: debounced.trim(), search: undefined }, { replace: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [debounced]);

  const query: TaskListQuery = {
    q: q || undefined,
    queue: params.queue,
    status: params.status,
    failedRunScope: terminalOnly ? "terminal" : undefined,
    taskName: params.taskName,
    cursor: params.cursor,
    direction: params.direction === "newer" ? "newer" : undefined,
    limit: PAGE_SIZE,
  };
  const refreshInterval = useRefreshInterval();
  const tasks = useQuery({
    queryKey: ["tasks", query, timeParams],
    // Relative time ranges resolve when fetching, so refreshes slide them.
    queryFn: ({ signal }) =>
      api.tasks({ ...query, ...resolveTimeRange(timeParams) }, signal),
    placeholderData: keepPreviousData,
    // Only the first page follows new runs; later pages stay put.  Text
    // searches scan many runs, so they are not repeated in the background.
    refetchInterval: params.cursor || q ? false : refreshInterval,
  });

  const [expanded, setExpanded] = useState<Set<string>>(new Set());
  const toggle = (runId: string) =>
    setExpanded((current) => {
      const next = new Set(current);
      if (next.has(runId)) next.delete(runId);
      else next.add(runId);
      return next;
    });

  const filtered = Boolean(
    q || params.queue || params.status || params.taskName || params.time,
  );
  const data = tasks.data;
  const items = data?.items ?? [];

  return (
    <div className="page">
      <PageHeader.Root>
        <PageHeader.Row>
          <PageHeader.Title level={1} tabIndex={-1}>
            Tasks
          </PageHeader.Title>
        </PageHeader.Row>
        <PageHeader.Description>
          Every run of every task, newest first. Each retry is its own run.
        </PageHeader.Description>
      </PageHeader.Root>

      <SearchAndFilterBar.Root
        role="search"
        aria-label="Search and filter runs"
      >
        <SearchAndFilterBar.Search>
          <Search
            density="compact"
            aria-label="Search runs"
            placeholder="Search names, IDs, workers, parameters, errors…"
            value={searchInput}
            data-page-search=""
            onValueChange={(value: string) => setSearchInput(value)}
            onKeyDown={(event) => {
              if (event.key === "Enter")
                update({ q: searchInput.trim(), search: undefined });
            }}
            endAdornment={
              searchInput ? (
                <IconButton
                  aria-label="Clear search"
                  onClick={() => {
                    setSearchInput("");
                    update({ q: undefined, search: undefined });
                  }}
                >
                  <CloseIcon />
                </IconButton>
              ) : null
            }
          />
        </SearchAndFilterBar.Search>
        <SearchAndFilterBar.Filters>
          <QueueFilter
            value={params.queue}
            onChange={(queue) => update({ queue })}
          />
          <StatusFilter
            value={params.status}
            onChange={(status) => update({ status, failedRunScope: undefined })}
          />
          <TaskNameFilter
            queue={params.queue}
            value={params.taskName}
            onChange={(taskName) => update({ taskName })}
          />
          <TimeRangePicker
            value={timeParams}
            onChange={(next) =>
              update({
                time: next.time,
                timeCenter: next.timeCenter,
                timeRadius: next.timeRadius,
                after: next.after,
                before: next.before,
              })
            }
          />
        </SearchAndFilterBar.Filters>
      </SearchAndFilterBar.Root>

      {params.status === "failed" ? (
        <div className="filter-extra">
          <SelectionControlAndLabel
            control={
              <Switch.Root
                checked={terminalOnly}
                onCheckedChange={(checked: boolean) =>
                  update({ failedRunScope: checked ? undefined : "all" })
                }
              >
                <Switch.Thumb />
              </Switch.Root>
            }
          >
            Only final attempts
          </SelectionControlAndLabel>
          <span className="small muted">
            {terminalOnly
              ? "Hiding failed attempts that were retried."
              : "Showing every failed attempt, including ones that were retried."}
          </span>
        </div>
      ) : null}

      {tasks.isError ? (
        <ErrorNotice
          error={tasks.error}
          title="Could not load runs"
          onRetry={() => tasks.refetch()}
        />
      ) : null}

      {tasks.isPending ? (
        <div aria-busy="true">
          <SkeletonText lines={8} />
        </div>
      ) : data ? (
        <>
          <ResultLine data={data} count={items.length} q={q} />
          {items.length === 0 ? (
            data.scanLimited && data.hasOlder ? null : (
              <Empty
                title={filtered ? "No runs match" : "No runs yet"}
                actions={
                  filtered ? (
                    <RouterButtonLink to="/tasks" hierarchy="secondary">
                      Clear filters
                    </RouterButtonLink>
                  ) : undefined
                }
              >
                {filtered
                  ? "Try a wider time range or fewer filters."
                  : "Runs show up here as soon as tasks are spawned."}
              </Empty>
            )
          ) : (
            <Stale stale={tasks.isPlaceholderData}>
              <RunTable
                items={items}
                q={q}
                expanded={expanded}
                onToggle={toggle}
                filters={{
                  queue: params.queue,
                  status: params.status,
                  taskName: params.taskName,
                }}
                onFilter={(changes) => update(changes)}
              />
            </Stale>
          )}
          {data.hasNewer || data.hasOlder ? (
            <CursorPager
              label="Run pages"
              summary={plural(items.length, "run")}
              hasNewer={data.hasNewer}
              hasOlder={data.hasOlder}
              newerCursor={data.newerCursor}
              olderCursor={data.olderCursor}
            />
          ) : null}
        </>
      ) : null}
    </div>
  );
}

function ResultLine({
  data,
  count,
  q,
}: {
  data: {
    searchMode?: string;
    scanLimited: boolean;
    scannedBack?: string;
    hasOlder: boolean;
    olderCursor?: string;
  };
  count: number;
  q: string;
}) {
  const now = useNow();
  const location = useLocation();
  const olderParams = new URLSearchParams(location.search);
  olderParams.delete("direction");
  if (data.olderCursor) olderParams.set("cursor", data.olderCursor);
  const older = useLinkProps(`/tasks?${olderParams}`);
  const partial = data.scanLimited && count < PAGE_SIZE && data.hasOlder;
  return (
    <div className="result-line" role="status">
      {data.searchMode === "id" ? (
        <span>
          Runs with ID <code>{q}</code>, or runs of the task with that ID.
        </span>
      ) : partial ? (
        <span>
          {count === 0 ? "No matches" : `${plural(count, "match", "matches")}`}{" "}
          among runs created since {formatRelative(data.scannedBack, now)}.
          Filters without an index search a window of recent runs at a time.{" "}
          <a {...older}>Search older runs</a>
        </span>
      ) : (
        <span>{plural(count, "run")}</span>
      )}
    </div>
  );
}

interface RunTableProps {
  items: RunSummary[];
  q: string;
  expanded: Set<string>;
  onToggle: (runId: string) => void;
  filters: { queue?: string; status?: string; taskName?: string };
  onFilter: (changes: Record<string, string | undefined>) => void;
}

function RunTable({
  items,
  q,
  expanded,
  onToggle,
  filters,
  onFilter,
}: RunTableProps) {
  const now = useNow();
  const onRowClick = (
    event: MouseEvent<HTMLTableRowElement>,
    runId: string,
  ) => {
    // Clicks on links, buttons and selected text keep their own meaning.
    const target = event.target as HTMLElement;
    if (target.closest("a, button, [role=button], input")) return;
    if (window.getSelection()?.toString()) return;
    onToggle(runId);
  };

  return (
    <Table.Container>
      <Table.Root aria-label="Runs" className="data-table">
        <Table.Head>
          <Table.Row>
            <Table.HeaderCell scope="col">
              <span className="visually-hidden">Details</span>
            </Table.HeaderCell>
            <Table.HeaderCell scope="col">Task</Table.HeaderCell>
            <Table.HeaderCell scope="col">Queue</Table.HeaderCell>
            <Table.HeaderCell scope="col">State</Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end">
              Attempt
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" measure="nowrap">
              Created
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end" measure="nowrap">
              Duration
            </Table.HeaderCell>
            <Table.HeaderCell scope="col">Worker</Table.HeaderCell>
          </Table.Row>
        </Table.Head>
        <Table.Body>
          {items.map((run) => {
            const isOpen = expanded.has(run.runId);
            const taskPath = pathWithQuery(`/tasks/${run.taskId}`, {
              queue: run.queueName,
              run: run.runId,
            });
            return (
              <Fragment key={run.runId}>
                <Table.Row
                  className="row-clickable"
                  data-expanded={isOpen || undefined}
                  onClick={(event) => onRowClick(event, run.runId)}
                >
                  <Table.Cell>
                    <IconButton
                      className="expand-button"
                      aria-label={
                        isOpen ? "Hide run details" : "Show run details"
                      }
                      aria-expanded={isOpen}
                      onClick={() => onToggle(run.runId)}
                    >
                      <KeyboardArrowRightIcon />
                    </IconButton>
                  </Table.Cell>
                  <Table.Cell measure={18}>
                    <div className="cell-stack">
                      <span className="cell-row">
                        <RouterLink to={taskPath} className="task-name">
                          <Highlight text={run.taskName} search={q} />
                        </RouterLink>
                        <QuickFilter
                          label={`task ${run.taskName}`}
                          active={filters.taskName === run.taskName}
                          onClick={() =>
                            onFilter({
                              taskName:
                                filters.taskName === run.taskName
                                  ? undefined
                                  : run.taskName,
                            })
                          }
                        />
                      </span>
                      <IdText id={run.taskId} label="Task ID" />
                      {run.match ? (
                        <span
                          className="match"
                          title={
                            run.matchField === "failure"
                              ? "Match in the failure"
                              : "Match in the parameters"
                          }
                        >
                          {run.matchField === "failure"
                            ? "error: "
                            : "params: "}
                          <Highlight text={run.match} search={q} />
                        </span>
                      ) : null}
                    </div>
                  </Table.Cell>
                  <Table.Cell>
                    <span className="cell-row">
                      <Highlight text={run.queueName} search={q} />
                      <QuickFilter
                        label={`queue ${run.queueName}`}
                        active={filters.queue === run.queueName}
                        onClick={() =>
                          onFilter({
                            queue:
                              filters.queue === run.queueName
                                ? undefined
                                : run.queueName,
                          })
                        }
                      />
                    </span>
                  </Table.Cell>
                  <Table.Cell>
                    <div className="cell-stack">
                      <span className="cell-row">
                        <StatusBadge status={run.status} />
                        <QuickFilter
                          label={statusLabel(run.status).toLowerCase()}
                          active={filters.status === run.status}
                          onClick={() =>
                            onFilter({
                              status:
                                filters.status === run.status
                                  ? undefined
                                  : run.status,
                            })
                          }
                        />
                      </span>
                      <StateNote run={run} now={now} />
                    </div>
                  </Table.Cell>
                  <Table.Cell align="end">
                    <span className="num">
                      {run.attempt}
                      <span className="muted"> / {run.maxAttempts ?? "∞"}</span>
                    </span>
                  </Table.Cell>
                  <Table.Cell measure="nowrap">
                    <Time value={run.createdAt} />
                  </Table.Cell>
                  <Table.Cell align="end" measure="nowrap">
                    <span className="num">{runDuration(run, now)}</span>
                  </Table.Cell>
                  <Table.Cell>
                    {run.workerId ? (
                      <span className="small mono">{run.workerId}</span>
                    ) : (
                      <span className="zero">—</span>
                    )}
                  </Table.Cell>
                </Table.Row>
                {isOpen ? (
                  <Table.Row className="detail-row">
                    <Table.Cell colSpan={8}>
                      <RunPreview run={run} taskPath={taskPath} />
                    </Table.Cell>
                  </Table.Row>
                ) : null}
              </Fragment>
            );
          })}
        </Table.Body>
      </Table.Root>
    </Table.Container>
  );
}

function StateNote({ run, now }: { run: RunSummary; now: number }) {
  if (run.status === "sleeping" && run.wakeEvent) {
    return <span className="small muted">for event {run.wakeEvent}</span>;
  }
  if (
    (run.status === "sleeping" || run.status === "pending") &&
    run.availableAt
  ) {
    const at = new Date(run.availableAt).getTime();
    if (at > now) {
      return (
        <span className="small muted">
          {run.status === "pending" ? "retry" : "wakes"}{" "}
          {formatRelative(at, now)}
        </span>
      );
    }
  }
  if (
    run.status !== run.taskStatus &&
    (run.taskStatus === "completed" ||
      run.taskStatus === "failed" ||
      run.taskStatus === "cancelled")
  ) {
    return (
      <span className="small muted">
        task {statusLabel(run.taskStatus).toLowerCase()}
      </span>
    );
  }
  if (run.status === "failed" && run.taskStatus !== "failed") {
    return <span className="small muted">retried</span>;
  }
  return null;
}

function QuickFilter({
  label,
  active,
  onClick,
}: {
  label: string;
  active: boolean;
  onClick: () => void;
}) {
  const text = active ? `Stop filtering by ${label}` : `Only show ${label}`;
  return (
    <Tooltip.Root>
      <Tooltip.Trigger
        render={
          <IconButton
            className="quick-filter"
            data-active={active || undefined}
            aria-label={text}
            aria-pressed={active}
            onClick={onClick}
          />
        }
      >
        <FilterAltIcon size={16} />
      </Tooltip.Trigger>
      <Tooltip.Portal>
        <Tooltip.Positioner>
          <Tooltip.Popup>{text}</Tooltip.Popup>
        </Tooltip.Positioner>
      </Tooltip.Portal>
    </Tooltip.Root>
  );
}

function RunPreview({ run, taskPath }: { run: RunSummary; taskPath: string }) {
  const detail = useQuery({
    queryKey: ["run", run.runId],
    queryFn: ({ signal }) => api.run(run.runId, run.queueName, signal),
  });
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => ref.current?.scrollIntoView({ block: "nearest" }), []);

  return (
    <div className="detail-panel" ref={ref}>
      <div className="detail-panel-head">
        <span className="cell-row small">
          Run <IdText id={run.runId} full copy label="Run ID" />
        </span>
        <RouterButtonLink
          to={taskPath}
          hierarchy="secondary"
          density="compact"
          iconEnd={<OpenInNewIcon />}
        >
          Open task
        </RouterButtonLink>
      </div>
      {detail.isError ? (
        <ErrorNotice error={detail.error} onRetry={() => detail.refetch()} />
      ) : detail.isPending ? (
        <SkeletonText lines={4} />
      ) : (
        <div className="two-col">
          {detail.data.run.failureReason !== undefined ? (
            <JsonView
              value={detail.data.run.failureReason}
              label="Failure"
              compact
            />
          ) : detail.data.run.result !== undefined ? (
            <JsonView value={detail.data.run.result} label="Result" compact />
          ) : detail.data.waits.length > 0 ? (
            <div className="panel" data-tone="information">
              {detail.data.waits.map((wait) => (
                <span key={wait.stepName}>
                  Step <code>{wait.stepName}</code> waits for event{" "}
                  <RouterLink
                    to={pathWithQuery("/events", {
                      queue: run.queueName,
                      q: wait.eventName,
                    })}
                  >
                    {wait.eventName}
                  </RouterLink>
                  {wait.timeoutAt ? (
                    <>
                      {" "}
                      until <Time value={wait.timeoutAt} />
                    </>
                  ) : null}
                </span>
              ))}
            </div>
          ) : null}
          <JsonView
            value={detail.data.task.params}
            label="Parameters"
            compact
            expandDepth={1}
          />
          {detail.data.checkpoints.length > 0 ? (
            <div className="panel">
              <span className="json-label">
                Checkpoints written by this run
              </span>
              <ul className="small">
                {detail.data.checkpoints.map((cp) => (
                  <li key={cp.stepName}>
                    <code>{cp.stepName}</code>{" "}
                    <span className="muted">
                      ({cp.status}, <Time value={cp.updatedAt} />)
                    </span>
                  </li>
                ))}
              </ul>
            </div>
          ) : null}
        </div>
      )}
    </div>
  );
}
