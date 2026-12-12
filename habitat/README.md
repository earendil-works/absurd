# Absurd Habitat

Habitat is the dashboard for [Absurd](https://github.com/earendil-works/absurd).
It shows the state of queues, tasks, runs, checkpoints and events, and lets you
retry and cancel tasks.  It connects straight to Postgres and is built on
[Elanor](https://elanor.earendil.com), Earendil's design system.

> **Warning:** Habitat has no built-in authentication. Deploy it behind an
> authenticating reverse proxy or otherwise restrict access to trusted users
> (for example, with a VPN or firewall). Do not expose it directly to the public
> internet: anyone who can reach it can view task data, checkpoints, and events,
> and retry or cancel tasks.

<div align="center">
  <img src="screenshot.png" width="720" alt="Screenshot of the Habitat overview">
</div>

## Installation

Download the latest binary from [GitHub Releases](https://github.com/earendil-works/absurd/releases/latest).

## Running

Start the habitat server:

```bash
habitat run -db-name your-database-name
```

The dashboard will be available at `http://localhost:7890` by default.

## What it shows

- **Overview**: running, ready and sleeping tasks across all queues, failures in
  the last hour, an activity chart, and a list of queues that need attention:
  ready tasks that nobody picks up, or a high share of failing runs.  Every
  number links to the matching tasks.
- **Queues**: per-queue counts, activity over the last hour or day, what is
  running right now, recent failures, and the queue's storage and cleanup
  policy.
- **Tasks**: every run, newest first, filtered by queue, state, task name and
  time ("last hour", or "around 14:05 ± 5 minutes" when looking into an
  incident).  Search matches task names, IDs, workers, parameters and error
  messages, and shows where it matched.  Rows expand in place to show the
  failure or result, the parameters and the checkpoints of that run.
- **Task**: a task's attempts, its outcome, what it waits for, its checkpoints
  (large ones load on demand) and its inputs.  Failed tasks can be retried,
  either in place or as a new task; active tasks can be cancelled.
- **Events**: emitted events with their payloads, and *awaited* events: those
  that tasks wait for but nobody has emitted yet, with the tasks waiting.

Paste a task or run ID into the box at the top to jump to it.  Press `/` to
focus search.  Filters and pages live in the URL, so every view can be
bookmarked and shared.  Data refreshes every 15 seconds (adjustable, and
paused while the tab is in the background); finished tasks are not refreshed.

## Large deployments

Habitat avoids queries whose cost grows with the size of a queue:

- Pages are addressed by run ID (keyset pagination), so the thousandth page is
  as cheap as the first.
- Task and run IDs are UUIDv7, so time filters become primary key ranges.  On
  partitioned queues, that also skips partitions outside the range.
- Running, ready and sleeping tasks are always counted exactly.  Finished tasks
  are counted exactly while a queue's task table is small (up to 48 MB) and
  estimated from Postgres' table statistics beyond that; estimates are marked
  with ≈.
- Activity charts count each time bucket separately and extrapolate very busy
  buckets from a sample; those show lighter.
- Filters that no index supports (search, task name, finished states) examine a
  bounded window of recent runs per request.  When a page comes up short, the
  list says how far back it looked and offers to continue with older runs.
- Queue statistics are shared between all open dashboards for a few seconds,
  and Habitat opens at most `-db-max-conns` connections.

## Configuration

Habitat can be configured via command-line flags or environment variables (prefixed with `HABITAT_`).

### Database Options

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `-db-url` | `HABITAT_DB_URL` | - | Full Postgres connection URL |
| `-db-host` | `HABITAT_DB_HOST` | `localhost` | Postgres host |
| `-db-port` | `HABITAT_DB_PORT` | `5432` | Postgres port |
| `-db-name` | `HABITAT_DB_NAME` | `absurd` | Database name |
| `-db-user` | `HABITAT_DB_USER` | - | Database user |
| `-db-password` | `HABITAT_DB_PASSWORD` | - | Database password |
| `-db-sslmode` | `HABITAT_DB_SSLMODE` | `disable` | SSL mode |
| `-db-max-conns` | `HABITAT_DB_MAX_CONNS` | `8` | Maximum open database connections |

### Server Options

| Flag | Environment Variable | Default | Description |
|------|---------------------|---------|-------------|
| `-listen` | `HABITAT_LISTEN` | `:7890` | Address to listen on |
| `-base-path` | `HABITAT_BASE_PATH` | - | Serve UI/API under a URL prefix (e.g. `/habitat`) |

When Habitat is behind a reverse proxy, it also honors `X-Forwarded-Prefix` (plus
`X-Forwarded-Path` / `X-Script-Name`) to generate correct UI and API URLs.

## Development

The UI is React with Elanor's components, in `ui/`; the server is Go and embeds
the built UI.

```bash
make dev     # Go server with reload on :7890, Vite dev server on :7891
make build   # bin/habitat with the UI embedded
make check   # go vet, go test, and a UI typecheck
make fmt     # gofmt and prettier
```

To have something to look at, `make demo` (or `uv run scripts/demo.py`) runs
workers and a producer against `ABSURD_DATABASE_URL` (default
`postgresql://localhost/absurd`, which must have the Absurd schema, e.g. from
`absurdctl init`).  It creates the queues `orders`, `emails`, `reports` and
`stalled` and keeps them busy with steps, retries, failures, sleeps and event
waits; pass `ARGS="--reset"` to start from empty queues or `ARGS="--rate 5"`
for more traffic.

The tests include an integration suite that runs the API against a real
Postgres with the Absurd schema.  It is skipped unless `HABITAT_TEST_DB_URL`
points at a server where the user can create databases:

```bash
HABITAT_TEST_DB_URL=postgres://postgres@localhost:5432/postgres?sslmode=disable make test
```
