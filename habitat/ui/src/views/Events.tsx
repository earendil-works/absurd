import { Fragment, useEffect, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import {
  Heading,
  IconButton,
  PageHeader,
  Search,
  SearchAndFilterBar,
  SegmentedControl,
  SkeletonText,
  Table,
  Text,
} from "@earendil-works/elanor-react";

import { CloseIcon, KeyboardArrowRightIcon } from "@/components/icons";
import { Empty, ErrorNotice, Stale } from "@/components/Feedback";
import { QueueFilter } from "@/components/Filters";
import { IdText } from "@/components/Ids";
import { JsonView } from "@/components/JsonView";
import { CursorPager } from "@/components/Pager";
import {
  pathWithQuery,
  RouterButtonLink,
  RouterLink,
} from "@/components/RouterLink";
import { Time } from "@/components/Time";
import { TimeRangePicker } from "@/components/TimeRangePicker";
import { api, type EventSummary } from "@/lib/api";
import { formatBytes, plural } from "@/lib/format";
import { useDebounced, useRefreshInterval, useUrlState } from "@/lib/hooks";
import { resolveTimeRange, TIME_KEYS, type TimeParams } from "@/lib/timerange";
import { Highlight } from "@/components/Highlight";

const KEYS = [
  "q",
  "eventName",
  "queue",
  "state",
  "cursor",
  ...TIME_KEYS,
] as const;
const PAGE_SIZE = 50;

type Mode = "emitted" | "awaited";

export default function Events() {
  const [params, update] = useUrlState(KEYS);
  // `eventName` is what earlier Habitat versions called the filter.
  const q = params.q ?? params.eventName ?? "";
  const mode: Mode = params.state === "awaited" ? "awaited" : "emitted";
  const timeParams: TimeParams = {
    time: params.time,
    timeCenter: params.timeCenter,
    timeRadius: params.timeRadius,
    after: params.after,
    before: params.before,
  };

  const [searchInput, setSearchInput] = useState(q);
  const debounced = useDebounced(searchInput, 300);
  useEffect(() => setSearchInput(q), [q]);
  useEffect(() => {
    if (debounced.trim() !== q.trim())
      update({ q: debounced.trim(), eventName: undefined }, { replace: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [debounced]);

  const refreshInterval = useRefreshInterval();
  const query = {
    queue: params.queue,
    q: q || undefined,
    state: mode === "awaited" ? ("awaited" as const) : undefined,
    cursor: params.cursor,
    limit: PAGE_SIZE,
  };
  const events = useQuery({
    queryKey: ["events", query, timeParams],
    queryFn: ({ signal }) =>
      api.events({ ...query, ...resolveTimeRange(timeParams) }, signal),
    placeholderData: keepPreviousData,
    refetchInterval: params.cursor ? false : refreshInterval,
  });
  const [open, setOpen] = useState<Set<string>>(new Set());
  const toggle = (key: string) =>
    setOpen((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });

  const items = events.data?.items ?? [];
  const filtered = Boolean(q || params.queue || params.time);

  return (
    <div className="page">
      <PageHeader.Root>
        <PageHeader.Row>
          <PageHeader.Title level={1} tabIndex={-1}>
            Events
          </PageHeader.Title>
          <PageHeader.Actions>
            <SegmentedControl.Root
              aria-label="Events to show"
              value={[mode]}
              onValueChange={(next: Mode[]) =>
                next[0] &&
                update({ state: next[0] === "awaited" ? "awaited" : undefined })
              }
            >
              <SegmentedControl.Item value="emitted">
                Emitted
              </SegmentedControl.Item>
              <SegmentedControl.Item value="awaited">
                Awaited
              </SegmentedControl.Item>
            </SegmentedControl.Root>
          </PageHeader.Actions>
        </PageHeader.Row>
        <PageHeader.Description>
          {mode === "emitted"
            ? "Events emitted to wake waiting tasks, newest first."
            : "Events that tasks wait for but that have not been emitted yet."}
        </PageHeader.Description>
      </PageHeader.Root>

      <SearchAndFilterBar.Root
        role="search"
        aria-label="Search and filter events"
      >
        <SearchAndFilterBar.Search>
          <Search
            density="compact"
            aria-label="Search event names"
            placeholder="Search event names…"
            value={searchInput}
            data-page-search=""
            onValueChange={(value: string) => setSearchInput(value)}
            endAdornment={
              searchInput ? (
                <IconButton
                  aria-label="Clear search"
                  onClick={() => {
                    setSearchInput("");
                    update({ q: undefined, eventName: undefined });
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
          {mode === "emitted" ? (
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
          ) : null}
        </SearchAndFilterBar.Filters>
      </SearchAndFilterBar.Root>

      {events.isError ? (
        <ErrorNotice
          error={events.error}
          title="Could not load events"
          onRetry={() => events.refetch()}
        />
      ) : null}

      {events.isPending ? (
        <div aria-busy="true">
          <SkeletonText lines={8} />
        </div>
      ) : items.length === 0 && !events.isError ? (
        <Empty
          title={
            mode === "awaited"
              ? "Nothing is waiting for an event"
              : filtered
                ? "No events match"
                : "No events yet"
          }
          actions={
            filtered ? (
              <RouterButtonLink
                to={mode === "awaited" ? "/events?state=awaited" : "/events"}
                hierarchy="secondary"
              >
                Clear filters
              </RouterButtonLink>
            ) : undefined
          }
        />
      ) : (
        <>
          <div className="result-line" role="status">
            {plural(items.length, "event")}
          </div>
          <Stale stale={events.isPlaceholderData}>
            <Table.Container>
              <Table.Root aria-label="Events" className="data-table">
                <Table.Head>
                  <Table.Row>
                    <Table.HeaderCell scope="col">
                      <span className="visually-hidden">Details</span>
                    </Table.HeaderCell>
                    <Table.HeaderCell scope="col">Event</Table.HeaderCell>
                    <Table.HeaderCell scope="col">Queue</Table.HeaderCell>
                    <Table.HeaderCell scope="col" measure="nowrap">
                      {mode === "awaited" ? "Awaited since" : "Emitted"}
                    </Table.HeaderCell>
                    {mode === "emitted" ? (
                      <>
                        <Table.HeaderCell scope="col">Payload</Table.HeaderCell>
                        <Table.HeaderCell scope="col" align="end">
                          Size
                        </Table.HeaderCell>
                      </>
                    ) : (
                      <Table.HeaderCell scope="col" align="end">
                        Waiting tasks
                      </Table.HeaderCell>
                    )}
                  </Table.Row>
                </Table.Head>
                <Table.Body>
                  {items.map((event) => {
                    const key = `${event.queueName}\u0000${event.eventName}`;
                    const isOpen = open.has(key);
                    return (
                      <Fragment key={key}>
                        <Table.Row
                          className="row-clickable"
                          data-expanded={isOpen || undefined}
                          onClick={(e) => {
                            if ((e.target as HTMLElement).closest("a, button"))
                              return;
                            toggle(key);
                          }}
                        >
                          <Table.Cell>
                            <IconButton
                              className="expand-button"
                              aria-label={
                                isOpen ? "Hide details" : "Show details"
                              }
                              aria-expanded={isOpen}
                              onClick={() => toggle(key)}
                            >
                              <KeyboardArrowRightIcon />
                            </IconButton>
                          </Table.Cell>
                          <Table.Cell measure={16}>
                            <code>
                              <Highlight text={event.eventName} search={q} />
                            </code>
                          </Table.Cell>
                          <Table.Cell>
                            <RouterLink
                              to={`/queues/${encodeURIComponent(event.queueName)}`}
                              variant="inherit"
                            >
                              {event.queueName}
                            </RouterLink>
                          </Table.Cell>
                          <Table.Cell measure="nowrap">
                            <Time
                              value={
                                mode === "awaited"
                                  ? event.awaitedSince
                                  : event.emittedAt
                              }
                              fallback="No task waiting"
                            />
                          </Table.Cell>
                          {mode === "emitted" ? (
                            <>
                              <Table.Cell measure={20}>
                                <span className="preview">{event.preview}</span>
                              </Table.Cell>
                              <Table.Cell align="end" measure="nowrap">
                                <span className="num small">
                                  {formatBytes(event.payloadSize)}
                                </span>
                              </Table.Cell>
                            </>
                          ) : (
                            <Table.Cell align="end">
                              <span className="num">{event.waiting}</span>
                            </Table.Cell>
                          )}
                        </Table.Row>
                        {isOpen ? (
                          <Table.Row className="detail-row">
                            <Table.Cell colSpan={mode === "emitted" ? 6 : 5}>
                              <EventPanel event={event} />
                            </Table.Cell>
                          </Table.Row>
                        ) : null}
                      </Fragment>
                    );
                  })}
                </Table.Body>
              </Table.Root>
            </Table.Container>
          </Stale>
          {events.data?.olderCursor || params.cursor ? (
            <CursorPager
              label="Event pages"
              summary={plural(items.length, "event")}
              hasNewer={Boolean(params.cursor)}
              hasOlder={Boolean(events.data?.olderCursor)}
              olderCursor={events.data?.olderCursor}
            />
          ) : null}
        </>
      )}
    </div>
  );
}

function EventPanel({ event }: { event: EventSummary }) {
  const detail = useQuery({
    queryKey: ["event", event.queueName, event.eventName],
    queryFn: ({ signal }) =>
      api.event(event.queueName, event.eventName, signal),
  });
  if (detail.isError)
    return (
      <ErrorNotice error={detail.error} onRetry={() => detail.refetch()} />
    );
  if (detail.isPending) return <SkeletonText lines={3} />;
  const { payload, emitted, waiters } = detail.data;
  return (
    <div className="detail-panel two-col">
      {emitted ? (
        <JsonView value={payload ?? null} label="Payload" compact />
      ) : null}
      <div className="panel">
        <Heading level={3} size={6}>
          {waiters.length
            ? `${plural(waiters.length, "task")} waiting`
            : "No task is waiting for this event"}
        </Heading>
        {waiters.length ? (
          <ul className="small">
            {waiters.map((waiter) => (
              <li key={`${waiter.runId}-${waiter.stepName}`}>
                <RouterLink
                  to={pathWithQuery(`/tasks/${waiter.taskId}`, {
                    queue: event.queueName,
                    run: waiter.runId,
                  })}
                >
                  {waiter.taskName || "task"}
                </RouterLink>{" "}
                <IdText id={waiter.taskId} label="Task ID" /> at step{" "}
                <code>{waiter.stepName}</code>, since{" "}
                <Time value={waiter.createdAt} />
                {waiter.timeoutAt ? (
                  <>
                    , until <Time value={waiter.timeoutAt} />
                  </>
                ) : null}
              </li>
            ))}
          </ul>
        ) : emitted ? (
          <Text className="small muted">
            Tasks that awaited it have already been woken.
          </Text>
        ) : null}
      </div>
    </div>
  );
}
