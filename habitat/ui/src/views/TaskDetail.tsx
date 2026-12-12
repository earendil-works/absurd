import { Fragment, useEffect, useMemo, useState } from "react";
import { useParams, useSearchParams } from "react-router";
import { useQuery } from "@tanstack/react-query";
import {
  Button,
  Heading,
  IconButton,
  Notice,
  PageHeader,
  SkeletonText,
  Table,
  Text,
} from "@earendil-works/elanor-react";

import {
  KeyboardArrowRightIcon,
  ReplayIcon,
  CancelIcon,
} from "@/components/icons";
import { Empty, ErrorNotice } from "@/components/Feedback";
import { IdText } from "@/components/Ids";
import { asErrorLike, JsonView } from "@/components/JsonView";
import {
  pathWithQuery,
  RouterButtonLink,
  RouterLink,
} from "@/components/RouterLink";
import { StatusBadge } from "@/components/StatusBadge";
import { Time } from "@/components/Time";
import { CancelDialog, RetryDialog } from "@/components/TaskActions";
import {
  api,
  APIError,
  type Checkpoint,
  type Run,
  type TaskDetail as Detail,
} from "@/lib/api";
import {
  durationBetween,
  formatBytes,
  formatDuration,
  plural,
  runDuration,
} from "@/lib/format";
import { useNow, useRefreshInterval } from "@/lib/hooks";

const ACTIVE = new Set(["pending", "running", "sleeping"]);

export default function TaskDetail() {
  const { taskId = "" } = useParams();
  const [searchParams] = useSearchParams();
  const queueHint = searchParams.get("queue") ?? undefined;
  const focusRun = searchParams.get("run") ?? undefined;
  const refreshInterval = useRefreshInterval();

  const query = useQuery({
    queryKey: ["task", taskId, queueHint],
    queryFn: ({ signal }) => api.task(taskId, queueHint, signal),
    // Finished tasks do not change; only active ones are refreshed.
    refetchInterval: (q) =>
      q.state.data && !ACTIVE.has(q.state.data.task.status)
        ? false
        : refreshInterval,
  });
  const [message, setMessage] = useState<string | null>(null);
  const [retryOpen, setRetryOpen] = useState(false);
  const [cancelOpen, setCancelOpen] = useState(false);
  useEffect(() => setMessage(null), [taskId]);

  if (query.error instanceof APIError && query.error.status === 404) {
    return (
      <div className="page">
        <Empty
          title="Task not found"
          actions={
            <RouterButtonLink to="/tasks">Back to tasks</RouterButtonLink>
          }
        >
          No queue has a task with ID <code>{taskId}</code>. It may have been
          cleaned up after its retention period.
        </Empty>
      </div>
    );
  }

  const detail = query.data;
  const task = detail?.task;

  return (
    <div className="page">
      <nav className="crumbs" aria-label="Breadcrumb">
        <RouterLink to="/tasks" variant="inherit">
          Tasks
        </RouterLink>
        {task ? (
          <>
            <span aria-hidden="true">/</span>
            <RouterLink
              to={`/queues/${encodeURIComponent(task.queueName)}`}
              variant="inherit"
            >
              {task.queueName}
            </RouterLink>
          </>
        ) : null}
      </nav>
      <PageHeader.Root>
        <PageHeader.Row>
          <PageHeader.Title level={1} tabIndex={-1}>
            {task ? task.taskName : "Task"}
          </PageHeader.Title>
          {task ? (
            <PageHeader.Actions>
              {task.status === "failed" ? (
                <Button
                  iconStart={<ReplayIcon />}
                  onClick={() => setRetryOpen(true)}
                >
                  Retry
                </Button>
              ) : null}
              {ACTIVE.has(task.status) ? (
                <Button
                  hierarchy="secondary"
                  semantic="negative"
                  iconStart={<CancelIcon />}
                  onClick={() => setCancelOpen(true)}
                >
                  Cancel
                </Button>
              ) : null}
            </PageHeader.Actions>
          ) : null}
        </PageHeader.Row>
        <PageHeader.Description>
          <span className="page-subtitle">
            {task ? <StatusBadge status={task.status} /> : null}
            <IdText id={taskId} full copy label="Task ID" />
          </span>
        </PageHeader.Description>
      </PageHeader.Root>

      {message ? (
        <Notice.Root semantic="information" onClose={() => setMessage(null)}>
          <Notice.Icon />
          <Notice.Title>{message}</Notice.Title>
          <Notice.Close />
        </Notice.Root>
      ) : null}
      {query.isError ? (
        <ErrorNotice
          error={query.error}
          title="Could not load the task"
          onRetry={() => query.refetch()}
        />
      ) : null}

      {query.isPending ? (
        <div aria-busy="true">
          <SkeletonText lines={10} />
        </div>
      ) : detail && task ? (
        <>
          <Summary detail={detail} />
          <Waiting detail={detail} />
          <Outcome detail={detail} />
          <Runs detail={detail} focusRun={focusRun} />
          <Checkpoints detail={detail} />
          <section aria-labelledby="inputs-heading" className="stack">
            <Heading level={2} size={4} id="inputs-heading">
              Inputs
            </Heading>
            <div className="two-col">
              <JsonView value={task.params ?? null} label="Parameters" />
              {task.headers !== undefined ? (
                <JsonView
                  value={task.headers}
                  label="Headers"
                  expandDepth={1}
                />
              ) : null}
              {task.retryStrategy !== undefined ? (
                <JsonView value={task.retryStrategy} label="Retry strategy" />
              ) : null}
              {task.cancellation !== undefined ? (
                <JsonView
                  value={task.cancellation}
                  label="Cancellation policy"
                />
              ) : null}
            </div>
          </section>
          <RetryDialog
            task={task}
            open={retryOpen}
            onOpenChange={setRetryOpen}
            onDone={setMessage}
          />
          <CancelDialog
            task={task}
            open={cancelOpen}
            onOpenChange={setCancelOpen}
            onDone={setMessage}
          />
        </>
      ) : null}
    </div>
  );
}

function Fact({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="fact">
      <dt>{label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

function Summary({ detail }: { detail: Detail }) {
  const now = useNow();
  const { task, runs } = detail;
  const last = runs[0];
  const finishedAt =
    task.cancelledAt ??
    (task.status === "completed"
      ? last?.completedAt
      : task.status === "failed"
        ? last?.failedAt
        : undefined);
  const ordered = [...runs].reverse();
  return (
    <section className="panel" aria-label="Summary">
      <dl className="facts">
        <Fact label="Queue">
          <RouterLink to={`/queues/${encodeURIComponent(task.queueName)}`}>
            {task.queueName}
          </RouterLink>
        </Fact>
        <Fact label="Attempts">
          <span className="num">
            {task.attempts} of {task.maxAttempts ?? "unlimited"}
          </span>
        </Fact>
        <Fact label="Enqueued">
          <Time value={task.enqueuedAt} mode="absolute" />
        </Fact>
        <Fact label="First started">
          <Time value={task.firstStartedAt} fallback="Not yet" />
        </Fact>
        <Fact label={task.status === "cancelled" ? "Cancelled" : "Finished"}>
          <Time
            value={finishedAt}
            fallback={ACTIVE.has(task.status) ? "Not yet" : "—"}
          />
        </Fact>
        <Fact label="Total time">
          <span className="num">
            {formatDuration(
              durationBetween(task.enqueuedAt, finishedAt ?? now),
            )}
            {finishedAt ? "" : " so far"}
          </span>
        </Fact>
        {task.idempotencyKey ? (
          <Fact label="Idempotency key">
            <code>{task.idempotencyKey}</code>
          </Fact>
        ) : null}
      </dl>
      {ordered.length > 1 ? (
        <div className="attempt-track" aria-label="Attempts in order">
          {ordered.map((run) => (
            <a
              key={run.runId}
              href={`#run-${run.runId}`}
              className="num-link"
              title={`Attempt ${run.attempt}`}
            >
              <StatusBadge
                status={run.status}
                title={`Attempt ${run.attempt}: ${run.status}`}
              />
            </a>
          ))}
        </div>
      ) : null}
    </section>
  );
}

function Waiting({ detail }: { detail: Detail }) {
  const now = useNow();
  const { task, waits, runs } = detail;
  if (task.status !== "sleeping" && task.status !== "pending") return null;
  const current = runs[0];
  const openWaits = waits.filter((w) => !w.emitted);
  if (openWaits.length === 0 && !current?.availableAt) return null;
  return (
    <section
      className="panel"
      data-tone="information"
      aria-labelledby="waiting-heading"
    >
      <Heading level={2} size={5} id="waiting-heading">
        {task.status === "pending" ? "Queued" : "Waiting"}
      </Heading>
      {openWaits.map((wait) => (
        <Text key={`${wait.runId}-${wait.stepName}`}>
          Step <code>{wait.stepName}</code> started waiting for the event{" "}
          <RouterLink
            to={pathWithQuery("/events", {
              queue: task.queueName,
              q: wait.eventName,
              state: "awaited",
            })}
          >
            {wait.eventName}
          </RouterLink>{" "}
          <Time value={wait.createdAt} />
          {wait.timeoutAt ? (
            <>
              {" "}
              and times out <Time value={wait.timeoutAt} />
            </>
          ) : (
            " and waits without a timeout"
          )}
          .
        </Text>
      ))}
      {openWaits.length === 0 && current?.availableAt ? (
        new Date(current.availableAt).getTime() > now ? (
          <Text>
            {task.status === "pending" && current.attempt > 1
              ? "The next attempt starts"
              : "Resumes"}{" "}
            <Time value={current.availableAt} />.
          </Text>
        ) : (
          <Text>
            Ready <Time value={current.availableAt} />, waiting for a worker to
            claim it.
          </Text>
        )
      ) : null}
    </section>
  );
}

function Outcome({ detail }: { detail: Detail }) {
  const { task, runs } = detail;
  if (task.status === "completed") {
    const result = task.result ?? runs[0]?.result;
    if (result === undefined) return null;
    return (
      <section aria-label="Result">
        <JsonView value={result} label="Result" />
      </section>
    );
  }
  const failure = runs.find((r) => r.failureReason !== undefined);
  if (!failure || (task.status !== "failed" && task.status !== "pending"))
    return null;
  return (
    <section aria-label="Latest failure">
      <JsonView
        value={failure.failureReason}
        label={`${task.status === "failed" ? "Final failure" : "Last failure"}, attempt ${failure.attempt}`}
      />
    </section>
  );
}

function outcomeSummary(run: Run): React.ReactNode {
  if (run.failureReason !== undefined) {
    const error = asErrorLike(run.failureReason);
    const text = error
      ? `${error.name ? `${error.name}: ` : ""}${error.message}`
      : JSON.stringify(run.failureReason);
    return (
      <span className="failure-line" title={text}>
        {text.split("\n", 1)[0]}
      </span>
    );
  }
  if (run.wakeEvent)
    return <span className="small muted">waiting for {run.wakeEvent}</span>;
  if (run.result !== undefined)
    return <span className="preview">{JSON.stringify(run.result)}</span>;
  return null;
}

function Runs({ detail, focusRun }: { detail: Detail; focusRun?: string }) {
  const now = useNow();
  const [open, setOpen] = useState<Set<string>>(
    () => new Set(focusRun ? [focusRun] : []),
  );
  useEffect(() => {
    if (focusRun)
      document
        .getElementById(`run-${focusRun}`)
        ?.scrollIntoView({ block: "center" });
  }, [focusRun]);
  const toggle = (id: string) =>
    setOpen((current) => {
      const next = new Set(current);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });

  return (
    <section aria-labelledby="runs-heading" className="stack">
      <div className="section-head">
        <Heading level={2} size={4} id="runs-heading">
          Runs
        </Heading>
        {detail.runCount > detail.runs.length ? (
          <Text className="small muted">
            Latest {detail.runs.length} of {detail.runCount}.{" "}
            <RouterLink to={pathWithQuery("/tasks", { q: detail.task.taskId })}>
              All runs
            </RouterLink>
          </Text>
        ) : null}
      </div>
      <Table.Container>
        <Table.Root aria-labelledby="runs-heading" className="data-table">
          <Table.Head>
            <Table.Row>
              <Table.HeaderCell scope="col">
                <span className="visually-hidden">Details</span>
              </Table.HeaderCell>
              <Table.HeaderCell scope="col" align="end">
                Attempt
              </Table.HeaderCell>
              <Table.HeaderCell scope="col">State</Table.HeaderCell>
              <Table.HeaderCell scope="col">Outcome</Table.HeaderCell>
              <Table.HeaderCell scope="col" measure="nowrap">
                Created
              </Table.HeaderCell>
              <Table.HeaderCell scope="col" align="end">
                Duration
              </Table.HeaderCell>
              <Table.HeaderCell scope="col">Worker</Table.HeaderCell>
              <Table.HeaderCell scope="col">Run</Table.HeaderCell>
            </Table.Row>
          </Table.Head>
          <Table.Body>
            {detail.runs.map((run) => {
              const isOpen = open.has(run.runId);
              const hasDetail =
                run.failureReason !== undefined ||
                run.result !== undefined ||
                run.eventPayload !== undefined;
              return (
                <Fragment key={run.runId}>
                  <Table.Row
                    id={`run-${run.runId}`}
                    className={hasDetail ? "row-clickable" : undefined}
                    data-highlight={run.runId === focusRun || undefined}
                    data-expanded={isOpen || undefined}
                    onClick={(event) => {
                      if ((event.target as HTMLElement).closest("a, button"))
                        return;
                      if (hasDetail) toggle(run.runId);
                    }}
                  >
                    <Table.Cell>
                      {hasDetail ? (
                        <IconButton
                          className="expand-button"
                          aria-label={isOpen ? "Hide details" : "Show details"}
                          aria-expanded={isOpen}
                          onClick={() => toggle(run.runId)}
                        >
                          <KeyboardArrowRightIcon />
                        </IconButton>
                      ) : null}
                    </Table.Cell>
                    <Table.Cell align="end">
                      <span className="num">{run.attempt}</span>
                    </Table.Cell>
                    <Table.Cell>
                      <StatusBadge status={run.status} />
                    </Table.Cell>
                    <Table.Cell measure={24}>{outcomeSummary(run)}</Table.Cell>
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
                    <Table.Cell>
                      <IdText id={run.runId} copy label="Run ID" />
                    </Table.Cell>
                  </Table.Row>
                  {isOpen ? (
                    <Table.Row className="detail-row">
                      <Table.Cell colSpan={8}>
                        <div className="detail-panel two-col">
                          {run.failureReason !== undefined ? (
                            <JsonView
                              value={run.failureReason}
                              label="Failure"
                              compact
                            />
                          ) : null}
                          {run.result !== undefined ? (
                            <JsonView
                              value={run.result}
                              label="Result"
                              compact
                            />
                          ) : null}
                          {run.eventPayload !== undefined ? (
                            <JsonView
                              value={run.eventPayload}
                              label={`Event payload${run.wakeEvent ? `: ${run.wakeEvent}` : ""}`}
                              compact
                            />
                          ) : null}
                        </div>
                      </Table.Cell>
                    </Table.Row>
                  ) : null}
                </Fragment>
              );
            })}
          </Table.Body>
        </Table.Root>
      </Table.Container>
    </section>
  );
}

function Checkpoints({ detail }: { detail: Detail }) {
  const [open, setOpen] = useState<Set<string>>(new Set());
  const attemptByRun = useMemo(
    () => new Map(detail.runs.map((r) => [r.runId, r.attempt])),
    [detail.runs],
  );
  if (detail.checkpoints.length === 0) return null;
  const toggle = (name: string) =>
    setOpen((current) => {
      const next = new Set(current);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });
  const allOpen = open.size === detail.checkpoints.length;

  return (
    <section aria-labelledby="checkpoints-heading" className="stack">
      <div className="section-head">
        <Heading level={2} size={4} id="checkpoints-heading">
          Checkpoints
        </Heading>
        <span className="cell-row">
          <Text className="small muted">
            {plural(detail.checkpoints.length, "step")}, in the order they were
            saved
          </Text>
          <Button
            hierarchy="tertiary"
            density="compact"
            onClick={() =>
              setOpen(
                allOpen
                  ? new Set()
                  : new Set(detail.checkpoints.map((c) => c.stepName)),
              )
            }
          >
            {allOpen ? "Collapse all" : "Expand all"}
          </Button>
        </span>
      </div>
      <Table.Container>
        <Table.Root
          aria-labelledby="checkpoints-heading"
          className="data-table"
        >
          <Table.Head>
            <Table.Row>
              <Table.HeaderCell scope="col">
                <span className="visually-hidden">Details</span>
              </Table.HeaderCell>
              <Table.HeaderCell scope="col">Step</Table.HeaderCell>
              <Table.HeaderCell scope="col">Status</Table.HeaderCell>
              <Table.HeaderCell scope="col" align="end">
                Attempt
              </Table.HeaderCell>
              <Table.HeaderCell scope="col" measure="nowrap">
                Saved
              </Table.HeaderCell>
              <Table.HeaderCell scope="col" align="end">
                Size
              </Table.HeaderCell>
              <Table.HeaderCell scope="col">Value</Table.HeaderCell>
            </Table.Row>
          </Table.Head>
          <Table.Body>
            {detail.checkpoints.map((cp) => {
              const isOpen = open.has(cp.stepName);
              return (
                <Fragment key={cp.stepName}>
                  <Table.Row
                    className="row-clickable"
                    data-expanded={isOpen || undefined}
                    onClick={(event) => {
                      if ((event.target as HTMLElement).closest("a, button"))
                        return;
                      toggle(cp.stepName);
                    }}
                  >
                    <Table.Cell>
                      <IconButton
                        className="expand-button"
                        aria-label={isOpen ? "Hide value" : "Show value"}
                        aria-expanded={isOpen}
                        onClick={() => toggle(cp.stepName)}
                      >
                        <KeyboardArrowRightIcon />
                      </IconButton>
                    </Table.Cell>
                    <Table.Cell>
                      <code>{cp.stepName}</code>
                    </Table.Cell>
                    <Table.Cell>
                      <span className="small">{cp.status}</span>
                    </Table.Cell>
                    <Table.Cell align="end">
                      <span className="num">
                        {cp.ownerRunId
                          ? (attemptByRun.get(cp.ownerRunId) ?? "—")
                          : "—"}
                      </span>
                    </Table.Cell>
                    <Table.Cell measure="nowrap">
                      <Time value={cp.updatedAt} />
                    </Table.Cell>
                    <Table.Cell align="end" measure="nowrap">
                      <span className="num small">{formatBytes(cp.size)}</span>
                    </Table.Cell>
                    <Table.Cell measure={20}>
                      {cp.stateOmitted ? (
                        <span className="small muted">
                          Large value, loaded on demand
                        </span>
                      ) : (
                        <span className="preview">
                          {JSON.stringify(cp.state ?? null)}
                        </span>
                      )}
                    </Table.Cell>
                  </Table.Row>
                  {isOpen ? (
                    <Table.Row className="detail-row">
                      <Table.Cell colSpan={7}>
                        <div className="detail-panel">
                          <CheckpointValue
                            taskId={detail.task.taskId}
                            queue={detail.task.queueName}
                            checkpoint={cp}
                          />
                        </div>
                      </Table.Cell>
                    </Table.Row>
                  ) : null}
                </Fragment>
              );
            })}
          </Table.Body>
        </Table.Root>
      </Table.Container>
    </section>
  );
}

function CheckpointValue({
  taskId,
  queue,
  checkpoint,
}: {
  taskId: string;
  queue: string;
  checkpoint: Checkpoint;
}) {
  const full = useQuery({
    queryKey: ["checkpoint", taskId, checkpoint.stepName, checkpoint.updatedAt],
    queryFn: () => api.checkpointState(taskId, queue, checkpoint.stepName),
    enabled: Boolean(checkpoint.stateOmitted),
    staleTime: Infinity,
  });
  if (!checkpoint.stateOmitted) {
    return (
      <JsonView
        value={checkpoint.state ?? null}
        label={checkpoint.stepName}
        compact
      />
    );
  }
  if (full.isError)
    return <ErrorNotice error={full.error} onRetry={() => full.refetch()} />;
  if (full.isPending) return <SkeletonText lines={3} />;
  return (
    <JsonView
      value={full.data.state}
      label={checkpoint.stepName}
      expandDepth={1}
      compact
    />
  );
}
