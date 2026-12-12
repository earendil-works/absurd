import { useState } from "react";
import { useParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import {
  Card,
  Heading,
  KeyValue,
  Notice,
  PageHeader,
  SegmentedControl,
  SkeletonText,
  Table,
  Text,
} from "@earendil-works/elanor-react";

import { ActivityChart } from "@/components/ActivityChart";
import { Empty, ErrorNotice } from "@/components/Feedback";
import { IdText } from "@/components/Ids";
import {
  pathWithQuery,
  RouterButtonLink,
  RouterLink,
  useLinkProps,
} from "@/components/RouterLink";
import { StatusBadge } from "@/components/StatusBadge";
import { Time } from "@/components/Time";
import { api, APIError, type RunSummary } from "@/lib/api";
import {
  durationBetween,
  formatBytes,
  formatCompact,
  formatCount,
  formatDuration,
} from "@/lib/format";
import { queueHealth } from "@/lib/health";
import { useNow, useRefreshInterval } from "@/lib/hooks";

type Window = "1h" | "24h";

export default function QueueDetail() {
  const { queue: name = "" } = useParams();
  const [window, setWindow] = useState<Window>("1h");
  const refreshInterval = useRefreshInterval();
  const now = useNow();
  const query = useQuery({
    queryKey: ["queue", name, window],
    queryFn: ({ signal }) => api.queue(name, window, signal),
    refetchInterval: refreshInterval,
    placeholderData: (previous) => previous,
  });
  const queue = query.data?.queue;
  const health = queue ? queueHealth(queue, now) : null;
  const tasks = (params: Record<string, string>) =>
    pathWithQuery("/tasks", { queue: name, ...params });

  if (query.error instanceof APIError && query.error.status === 404) {
    return (
      <div className="page">
        <Empty
          title={`No queue named “${name}”`}
          actions={<RouterButtonLink to="/">Back to overview</RouterButtonLink>}
        >
          It may have been dropped.
        </Empty>
      </div>
    );
  }

  return (
    <div className="page">
      <nav className="crumbs" aria-label="Breadcrumb">
        <RouterLink to="/" variant="inherit">
          Overview
        </RouterLink>
      </nav>
      <PageHeader.Root>
        <PageHeader.Row>
          <PageHeader.Title level={1} tabIndex={-1}>
            {name}
          </PageHeader.Title>
          <PageHeader.Actions>
            <RouterButtonLink to={tasks({})} hierarchy="secondary">
              Tasks
            </RouterButtonLink>
            <RouterButtonLink
              to={pathWithQuery("/events", { queue: name })}
              hierarchy="secondary"
            >
              Events
            </RouterButtonLink>
          </PageHeader.Actions>
        </PageHeader.Row>
        {health ? (
          <PageHeader.Description>
            <span className="health">
              <span
                className={`health-dot health-${health.level}`}
                aria-hidden="true"
              />
              {health.summary}
            </span>
          </PageHeader.Description>
        ) : null}
      </PageHeader.Root>

      {query.isError ? (
        <ErrorNotice error={query.error} onRetry={() => query.refetch()} />
      ) : null}
      {queue?.error ? (
        <Notice.Root semantic="warning" live={false}>
          <Notice.Icon />
          <Notice.Title>{queue.error}</Notice.Title>
        </Notice.Root>
      ) : null}

      {!queue ? (
        query.isPending ? (
          <div aria-busy="true">
            <SkeletonText lines={6} />
          </div>
        ) : null
      ) : (
        <>
          <div className="stat-grid">
            <LinkedCard
              label="Running"
              value={formatCount(queue.running)}
              to={tasks({ status: "running" })}
            />
            <LinkedCard
              label="Ready"
              value={formatCount(queue.ready)}
              description={
                queue.oldestReadyAt
                  ? `Oldest waiting ${formatDuration(now - new Date(queue.oldestReadyAt).getTime())}`
                  : queue.pending > 0
                    ? `${formatCount(queue.pending)} scheduled for later`
                    : "Nothing waiting"
              }
              to={tasks({ status: "pending" })}
            />
            <LinkedCard
              label="Sleeping"
              value={formatCount(queue.sleeping)}
              to={tasks({ status: "sleeping" })}
            />
            <LinkedCard
              label="Completed"
              value={`${queue.countsExact ? "" : "≈ "}${formatCompact(queue.completed)}`}
              to={tasks({ status: "completed" })}
            />
            <LinkedCard
              label="Failed"
              value={`${queue.countsExact ? "" : "≈ "}${formatCompact(queue.failed)}`}
              description="Tasks out of attempts"
              to={tasks({ status: "failed" })}
            />
            <LinkedCard
              label="Cancelled"
              value={`${queue.countsExact ? "" : "≈ "}${formatCompact(queue.cancelled)}`}
              to={tasks({ status: "cancelled" })}
            />
          </div>
          {!queue.countsExact ? (
            <Text className="small muted">
              Totals marked ≈ are estimated from table statistics; the task
              table holds {formatBytes(queue.taskTableBytes)}, too much to count
              on every refresh.
            </Text>
          ) : null}

          <section className="panel" aria-labelledby="activity-heading">
            <div className="section-head">
              <Heading level={2} size={4} id="activity-heading">
                Activity
              </Heading>
              <SegmentedControl.Root
                density="compact"
                aria-label="Activity window"
                value={[window]}
                onValueChange={(next: Window[]) =>
                  next[0] && setWindow(next[0])
                }
              >
                <SegmentedControl.Item value="1h">
                  Last hour
                </SegmentedControl.Item>
                <SegmentedControl.Item value="24h">
                  Last 24 hours
                </SegmentedControl.Item>
              </SegmentedControl.Root>
            </div>
            {queue.activity ? (
              <ActivityChart
                activity={queue.activity}
                label={`${name}, ${window === "1h" ? "last hour" : "last 24 hours"}`}
              />
            ) : (
              <Text className="muted">Activity is unavailable.</Text>
            )}
          </section>

          <div className="two-col">
            <RecentRuns
              title="Running now"
              queue={name}
              status="running"
              empty="Nothing is running."
              moreTo={tasks({ status: "running" })}
            />
            <RecentRuns
              title="Recent failures"
              queue={name}
              status="failed"
              empty="No failed runs."
              moreTo={tasks({ status: "failed", failedRunScope: "all" })}
            />
          </div>

          <section className="panel" aria-labelledby="config-heading">
            <Heading level={2} size={4} id="config-heading">
              Configuration
            </Heading>
            <KeyValue.Grid>
              <KeyValue.Key>Created</KeyValue.Key>
              <KeyValue.Value>
                <Time value={queue.createdAt} mode="absolute" />
              </KeyValue.Value>
              {queue.storageMode ? (
                <>
                  <KeyValue.Key>Storage</KeyValue.Key>
                  <KeyValue.Value>{queue.storageMode}</KeyValue.Value>
                </>
              ) : null}
              {queue.cleanupTtl ? (
                <>
                  <KeyValue.Key>Cleanup</KeyValue.Key>
                  <KeyValue.Value>
                    after {queue.cleanupTtl}
                    {queue.cleanupLimit
                      ? `, up to ${formatCount(queue.cleanupLimit)} per run`
                      : ""}
                  </KeyValue.Value>
                </>
              ) : null}
              {queue.storageMode === "partitioned" ? (
                <>
                  <KeyValue.Key>Partitions</KeyValue.Key>
                  <KeyValue.Value>
                    {queue.partitionLookback} back, {queue.partitionLookahead}{" "}
                    ahead; default partition {queue.defaultPartition}; detach{" "}
                    {queue.detachMode}
                    {queue.detachMode !== "none" && queue.detachMinAge
                      ? ` after ${queue.detachMinAge}`
                      : ""}
                  </KeyValue.Value>
                </>
              ) : null}
              <KeyValue.Key>Task table</KeyValue.Key>
              <KeyValue.Value>
                {formatBytes(queue.taskTableBytes)},{" "}
                {queue.countsExact ? "" : "about "}
                {formatCount(queue.total)} tasks
              </KeyValue.Value>
            </KeyValue.Grid>
          </section>
        </>
      )}
    </div>
  );
}

function LinkedCard({
  label,
  value,
  description,
  to,
}: {
  label: string;
  value: string;
  description?: string;
  to: string;
}) {
  const link = useLinkProps(to);
  return (
    <Card
      className="stat"
      label={label}
      value={value}
      description={description}
      render={<a {...link} />}
    />
  );
}

function RecentRuns({
  title,
  queue,
  status,
  empty,
  moreTo,
}: {
  title: string;
  queue: string;
  status: "running" | "failed";
  empty: string;
  moreTo: string;
}) {
  const refreshInterval = useRefreshInterval();
  const now = useNow();
  const query = useQuery({
    queryKey: ["tasks", { queue, status, limit: 8 }],
    queryFn: ({ signal }) => api.tasks({ queue, status, limit: 8 }, signal),
    refetchInterval: refreshInterval,
  });
  const id = `recent-${status}`;
  return (
    <section className="panel" aria-labelledby={id}>
      <div className="section-head">
        <Heading level={2} size={5} id={id}>
          {title}
        </Heading>
        <RouterLink to={moreTo}>View all</RouterLink>
      </div>
      {query.isError ? (
        <ErrorNotice error={query.error} />
      ) : query.isPending ? (
        <SkeletonText lines={3} />
      ) : query.data.items.length === 0 ? (
        <Text className="muted">{empty}</Text>
      ) : (
        <Table.Container>
          <Table.Root aria-labelledby={id} className="data-table">
            <Table.Body>
              {query.data.items.map((run: RunSummary) => (
                <Table.Row key={run.runId}>
                  <Table.Cell>
                    <div className="cell-stack">
                      <RouterLink
                        to={`/tasks/${run.taskId}?queue=${encodeURIComponent(run.queueName)}&run=${run.runId}`}
                      >
                        {run.taskName}
                      </RouterLink>
                      <IdText id={run.taskId} label="Task ID" />
                    </div>
                  </Table.Cell>
                  <Table.Cell>
                    <StatusBadge status={run.status} />
                  </Table.Cell>
                  <Table.Cell align="end" measure="nowrap">
                    {status === "running" ? (
                      <span className="num" title="Running for">
                        {formatDuration(durationBetween(run.startedAt, now))}
                      </span>
                    ) : (
                      <Time value={run.failedAt ?? run.createdAt} />
                    )}
                  </Table.Cell>
                </Table.Row>
              ))}
            </Table.Body>
          </Table.Root>
        </Table.Container>
      )}
    </section>
  );
}
