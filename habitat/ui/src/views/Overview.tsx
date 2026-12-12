import { useMemo } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  Card,
  Heading,
  Notice,
  PageHeader,
  SkeletonText,
  Table,
  Text,
} from "@earendil-works/elanor-react";

import { ActivityChart } from "@/components/ActivityChart";
import { Empty, ErrorNotice, Stale } from "@/components/Feedback";
import {
  pathWithQuery,
  RouterLink,
  useLinkProps,
} from "@/components/RouterLink";
import { Time } from "@/components/Time";
import { api, type Activity, type QueueStats } from "@/lib/api";
import {
  formatCompact,
  formatCount,
  formatDuration,
  formatRelative,
  plural,
} from "@/lib/format";
import { queueHealth } from "@/lib/health";
import { useNow, useRefreshInterval } from "@/lib/hooks";

export default function Overview() {
  const refreshInterval = useRefreshInterval();
  const query = useQuery({
    queryKey: ["queues"],
    queryFn: ({ signal }) => api.queues(signal),
    refetchInterval: refreshInterval,
  });
  const now = useNow();
  const queues = query.data?.queues ?? [];
  const totals = useMemo(() => summarize(queues), [queues]);
  const attention = queues
    .map((queue) => ({ queue, health: queueHealth(queue, now) }))
    .filter(
      ({ health }) => health.level === "warning" || health.level === "negative",
    );

  return (
    <div className="page">
      <PageHeader.Root>
        <PageHeader.Row>
          <PageHeader.Title level={1} tabIndex={-1}>
            Overview
          </PageHeader.Title>
        </PageHeader.Row>
        <PageHeader.Description>
          {query.data
            ? `${plural(queues.length, "queue")} · updated ${formatRelative(query.data.generatedAt, now)}`
            : "The state of every queue."}
        </PageHeader.Description>
      </PageHeader.Root>

      {query.isError ? (
        <ErrorNotice
          error={query.error}
          title="Could not load queues"
          onRetry={() => query.refetch()}
        />
      ) : null}

      {query.isPending ? (
        <div aria-busy="true">
          <SkeletonText lines={6} />
        </div>
      ) : queues.length === 0 && !query.isError ? (
        <Empty title="No queues yet">
          Queues appear here once they are created, for example when a worker
          starts or with <code>absurdctl create-queue</code>.
        </Empty>
      ) : (
        <Stale
          stale={
            query.isFetching && !query.isPending && query.isPlaceholderData
          }
        >
          <div className="stack">
            <div className="stat-grid">
              <StatCard
                label="Running"
                value={formatCount(totals.running)}
                description="Claimed by a worker"
                to="/tasks?status=running"
              />
              <StatCard
                label="Ready"
                value={formatCount(totals.ready)}
                description={
                  totals.oldestReadyAt
                    ? `Oldest waiting ${formatDuration(now - new Date(totals.oldestReadyAt).getTime())}`
                    : "Nothing waiting"
                }
                to="/tasks?status=pending"
                tone={
                  totals.oldestReadyAt &&
                  now - new Date(totals.oldestReadyAt).getTime() > 5 * 60_000
                    ? "warning"
                    : undefined
                }
              />
              <StatCard
                label="Sleeping"
                value={formatCount(totals.sleeping)}
                description="Waiting for a timer or event"
                to="/tasks?status=sleeping"
              />
              <StatCard
                label="Failed in the last hour"
                value={formatCount(totals.activity.failed)}
                description={`${formatCount(totals.activity.completed)} completed`}
                to="/tasks?status=failed&failedRunScope=all&time=1h"
                tone={totals.activity.failed > 0 ? "negative" : undefined}
              />
            </div>

            {attention.length > 0 ? (
              <section
                className="attention"
                aria-labelledby="attention-heading"
              >
                <Heading level={2} size={4} id="attention-heading">
                  Needs attention
                </Heading>
                {attention.map(({ queue, health }) => (
                  <Notice.Root
                    key={queue.queueName}
                    semantic={
                      health.level === "negative" ? "negative" : "warning"
                    }
                    live={false}
                  >
                    <Notice.Icon />
                    <Notice.Title>
                      <RouterLink
                        to={`/queues/${encodeURIComponent(queue.queueName)}`}
                      >
                        {queue.queueName}
                      </RouterLink>
                      : {health.summary}
                    </Notice.Title>
                  </Notice.Root>
                ))}
              </section>
            ) : null}

            <section className="panel" aria-labelledby="activity-heading">
              <div className="section-head">
                <Heading level={2} size={4} id="activity-heading">
                  Last hour
                </Heading>
                <Text className="small muted">
                  Runs started per 5 minutes, by their current state
                </Text>
              </div>
              <ActivityChart
                activity={totals.activity}
                label="All queues, last hour"
              />
            </section>

            <section aria-labelledby="queues-heading" className="stack">
              <Heading level={2} size={4} id="queues-heading">
                Queues
              </Heading>
              <QueueTable queues={queues} now={now} />
            </section>
          </div>
        </Stale>
      )}
    </div>
  );
}

function StatCard({
  label,
  value,
  description,
  to,
  tone,
}: {
  label: string;
  value: string;
  description: string;
  to: string;
  tone?: "warning" | "negative";
}) {
  const link = useLinkProps(to);
  return (
    <Card
      className="stat"
      data-tone={tone}
      label={label}
      value={value}
      description={description}
      render={<a {...link} />}
    />
  );
}

function NumberLink({
  value,
  to,
  tone,
}: {
  value: number;
  to: string;
  tone?: "negative" | "warning";
}) {
  const link = useLinkProps(to);
  if (value === 0) return <span className="num zero">0</span>;
  return (
    <a {...link} className={`num num-link ${tone ? `tone-${tone}` : ""}`}>
      {formatCompact(value)}
    </a>
  );
}

function QueueTable({ queues, now }: { queues: QueueStats[]; now: number }) {
  return (
    <Table.Container>
      <Table.Root aria-label="Queues" className="data-table">
        <Table.Head>
          <Table.Row>
            <Table.HeaderCell scope="col">Queue</Table.HeaderCell>
            <Table.HeaderCell scope="col">State</Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end">
              Running
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end">
              Ready
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end">
              Sleeping
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" measure="nowrap">
              Oldest ready
            </Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end" measure="nowrap">
              Failed (1h)
            </Table.HeaderCell>
            <Table.HeaderCell scope="col">Last hour</Table.HeaderCell>
            <Table.HeaderCell scope="col" align="end" measure="nowrap">
              All tasks
            </Table.HeaderCell>
          </Table.Row>
        </Table.Head>
        <Table.Body>
          {queues.map((queue) => {
            const health = queueHealth(queue, now);
            const q = queue.queueName;
            const tasks = (params: Record<string, string>) =>
              pathWithQuery("/tasks", { queue: q, ...params });
            return (
              <Table.Row key={q}>
                <Table.HeaderCell scope="row">
                  <RouterLink to={`/queues/${encodeURIComponent(q)}`}>
                    {q}
                  </RouterLink>
                </Table.HeaderCell>
                <Table.Cell>
                  <span className="health small">
                    <span
                      className={`health-dot health-${health.level}`}
                      aria-hidden="true"
                    />
                    {health.summary}
                  </span>
                </Table.Cell>
                <Table.Cell align="end">
                  <NumberLink
                    value={queue.running}
                    to={tasks({ status: "running" })}
                  />
                </Table.Cell>
                <Table.Cell align="end">
                  <NumberLink
                    value={queue.ready}
                    to={tasks({ status: "pending" })}
                  />
                  {queue.pending > queue.ready ? (
                    <span
                      className="small muted"
                      title="Pending tasks scheduled for later, such as retries waiting out their backoff"
                    >
                      {" "}
                      +{formatCompact(queue.pending - queue.ready)} later
                    </span>
                  ) : null}
                </Table.Cell>
                <Table.Cell align="end">
                  <NumberLink
                    value={queue.sleeping}
                    to={tasks({ status: "sleeping" })}
                  />
                </Table.Cell>
                <Table.Cell measure="nowrap">
                  {queue.oldestReadyAt ? (
                    <Time value={queue.oldestReadyAt} />
                  ) : (
                    <span className="zero">—</span>
                  )}
                </Table.Cell>
                <Table.Cell align="end">
                  <NumberLink
                    value={queue.activity?.failed ?? 0}
                    to={tasks({
                      status: "failed",
                      failedRunScope: "all",
                      time: "1h",
                    })}
                    tone="negative"
                  />
                </Table.Cell>
                <Table.Cell>
                  {queue.activity ? (
                    <ActivityChart
                      compact
                      activity={queue.activity}
                      label={`${q}, last hour`}
                    />
                  ) : null}
                </Table.Cell>
                <Table.Cell align="end" measure="nowrap">
                  <span
                    className="num"
                    title={
                      queue.countsExact
                        ? `${formatCount(queue.completed)} completed, ${formatCount(queue.failed)} failed, ${formatCount(queue.cancelled)} cancelled`
                        : "Estimated from table statistics, as counting this many tasks would be slow"
                    }
                  >
                    {queue.countsExact ? "" : "≈ "}
                    {formatCompact(queue.total)}
                  </span>
                </Table.Cell>
              </Table.Row>
            );
          })}
        </Table.Body>
      </Table.Root>
    </Table.Container>
  );
}

interface Totals {
  running: number;
  ready: number;
  sleeping: number;
  oldestReadyAt?: string;
  activity: Activity;
}

function summarize(queues: QueueStats[]): Totals {
  const withActivity = queues.filter((q) => q.activity);
  const template = withActivity[0]?.activity;
  const activity: Activity = {
    windowSeconds: template?.windowSeconds ?? 3600,
    bucketSeconds: template?.bucketSeconds ?? 300,
    sampled: withActivity.some((q) => q.activity!.sampled),
    created: 0,
    completed: 0,
    failed: 0,
    buckets: (template?.buckets ?? []).map((b) => ({
      start: b.start,
      completed: 0,
      failed: 0,
      cancelled: 0,
      active: 0,
    })),
  };
  const totals: Totals = { running: 0, ready: 0, sleeping: 0, activity };
  for (const q of queues) {
    totals.running += q.running;
    totals.ready += q.ready;
    totals.sleeping += q.sleeping;
    if (
      q.oldestReadyAt &&
      (!totals.oldestReadyAt || q.oldestReadyAt < totals.oldestReadyAt)
    ) {
      totals.oldestReadyAt = q.oldestReadyAt;
    }
    if (!q.activity) continue;
    activity.created += q.activity.created;
    activity.completed += q.activity.completed;
    activity.failed += q.activity.failed;
    q.activity.buckets.forEach((b, i) => {
      const target = activity.buckets[i];
      if (!target) return;
      target.completed += b.completed;
      target.failed += b.failed;
      target.cancelled += b.cancelled;
      target.active += b.active;
      if (b.estimated) target.estimated = true;
    });
  }
  return totals;
}
