# PgFlow

[![Hex.pm](https://img.shields.io/hexpm/v/pgflow.svg)](https://hex.pm/packages/pgflow)
[![Hex Docs](https://img.shields.io/badge/hex-docs-blue.svg)](https://hexdocs.pm/pgflow)
[![License](https://img.shields.io/hexpm/l/pgflow.svg)](https://github.com/agoodway/pgflow/blob/main/LICENSE)

> Workflows, background jobs and cron in Elixir and Postgres powered by PGMQ.

A native Elixir implementation of [pgflow](https://pgflow.dev) — a PostgreSQL-based workflow engine built on [pgmq](https://github.com/pgmq/pgmq). Define multi-step DAG workflows ("flows"), one-off background jobs ("jobs"), and scheduled cron jobs and flows — all backed by the same PostgreSQL queuing infrastructure with retries, visibility timeouts, and delivery guarantees. Built on OTP with supervised workers, adaptive backoff polling, and an optional LISTEN/NOTIFY strategy for low-latency task dispatch. Compatible with the TypeScript/Deno [pgflow](https://github.com/pgflow-dev/pgflow) project, sharing the same database schema and SQL functions.

## Why PgFlow?

- **No extra infrastructure** — Runs entirely in PostgreSQL using pgmq. No Redis, no external queue service.
- **Queryable state** — All workflow state lives in SQL tables. Debug with `SELECT * FROM pgflow.runs`.
- **Automatic retries** — Failed steps retry with exponential backoff. Only failed steps retry, not the whole workflow.
- **Parallel processing** — Steps run concurrently when dependencies allow. Fan-out with `map` for array processing.
- **Conditional steps** — Elixir supports pgflow 0.14 conditional steps (`if` / `if_not` / `when_unmet` / `when_exhausted`).
- **Cross-language** — Same flows can be processed by Elixir or Deno (Supabase) workers side-by-side.

## Further Reading

- [COMPARISON.md](docs/COMPARISON.md) — PgFlow vs Oban, Broadway, Temporal, Inngest, and others
- [ELIXIR_VS_SUPABASE.md](docs/ELIXIR_VS_SUPABASE.md) — Elixir vs Deno/TypeScript (Supabase) implementation
- [ARCHITECTURE.md](docs/ARCHITECTURE.md) — OTP supervision tree, worker model, and internals
- [UPSTREAM_COMPATIBILITY.md](docs/UPSTREAM_COMPATIBILITY.md) — Pinned upstream SHA, overlays, and schema contract
- [UPGRADING_UPSTREAM_2026_09.md](docs/UPGRADING_UPSTREAM_2026_09.md) — Upgrade to core V02 and helpers V05
- [UPGRADING_UPSTREAM_2026_10.md](docs/UPGRADING_UPSTREAM_2026_10.md) — Stop-and-drain upgrade to pgflow 0.17.2 (core V03, helpers V07)
- [LIVE_CLIENT.md](docs/LIVE_CLIENT.md) — LiveView integration for real-time flow/job tracking

## Prerequisites

- Elixir 1.18+
- PostgreSQL 17+ with:
  - **pgmq** — pgflow's queue backbone. The `mix pgflow.gen.pgmq_migration` task installs it via SQL (works on Neon, self-hosted, and any plain Postgres). Skip this step if your environment already ships pgmq (e.g. Supabase projects or managed services where pgmq is pre-enabled).
  - **pg_cron** (optional) — requires two server-level settings before `CREATE EXTENSION pg_cron` will succeed:
    - `shared_preload_libraries = 'pg_cron'` (requires a Postgres restart)
    - `cron.database_name = '<your_app_db>'` — pg_cron's metadata lives in exactly one DB; defaults to `postgres`

    Supported on Neon, AWS RDS (PG 12.5+), Aurora (PG 12.6+), and Supabase — each with its own setup path (parameter groups, API calls, etc. — check your host's docs). If your host doesn't support pg_cron, generate extensions with `mix pgflow.gen.postgres_extensions_migration --no-cron`. PgFlow then runs recurring schedules in Elixir.
  - Standard extensions: `citext`, `pg_trgm`, `pgcrypto`.
- An Ecto repository

The provided Docker setup (Postgres 17) includes all extensions pre-configured.

## Installation

Add `pgflow` to your dependencies in `mix.exs`:

```elixir
def deps do
  [
    {:pgflow, "~> 0.10.0"}
  ]
end
```

Then fetch dependencies:

```bash
mix deps.get
```

### Upgrading

For existing installations, follow the [upgrade guide](docs/UPGRADING_UPSTREAM_2026_10.md).

## Quick Start

### 1. Database Setup

**For library development**, start the dedicated integration database:

```bash
docker compose -f test/support/db/compose.yaml up -d
PGFLOW_REQUIRE_DB=1 mix test
```

Postgres is available at `localhost:54323` (user: `postgres`, password:
`postgres`, database: `pgflow_test`). The test helper installs the extensions
and PgFlow schema through the library's migrations; the image does not preload
that schema.

The repository-root `docker compose up -d` serves the demo instead, with
`pgflow_demo_dev` as its primary database. Both Compose configurations use
port 54323, so run only one at a time.

**For your application**, generate consumer migrations using the setup tasks. Each writes one wrapper migration into your app's `priv/repo/migrations/`:

```bash
# 1. Install citext, pg_trgm, pgcrypto and optionally pg_cron.
#    Pass `--no-cron` if pg_cron isn't available on your host.
mix pgflow.gen.postgres_extensions_migration

# 2. Install pgmq (unless your Postgres already provides it as an extension —
#    e.g. Supabase. On most hosts pgmq isn't native; use this task).
mix pgflow.gen.pgmq_migration

# 3. Install the pgflow schema + Elixir helper functions. Add `--dashboard`
#    to also install the LiveView dashboard schema. `--no-helpers` skips
#    the Elixir-binding SQL helpers (only useful if you're using a
#    different client).
mix pgflow.setup

# 4. Apply everything.
mix ecto.migrate
```

The generated `setup_pgflow.exs` migration calls
`PgFlow.Migration.up(version: 3)` and `PgFlow.HelpersMigration.up(version: 8)`.
The versions are pinned so a later library release cannot change a replayed
migration. A bare `up()` installs the newest bundled version, so pin wrappers
generated by older releases to the versions they originally installed (see the
[0.17.2 upgrade guide](docs/UPGRADING_UPSTREAM_2026_10.md)).
Ecto does not rerun an already recorded wrapper when the dependency changes.
When a release adds a core or helpers version, generate a new wrapper with
`mix pgflow.setup --upgrade`. pgflow 0.7.0 follows the
[0.17.2 upgrade procedure](docs/UPGRADING_UPSTREAM_2026_10.md). The previous
core V02 upgrade stays in the
[September procedure](docs/UPGRADING_UPSTREAM_2026_09.md).

### 2. Define a Flow

```elixir
defmodule MyApp.Flows.ProcessOrder do
  use PgFlow.Flow

  @flow queue: :process_order, max_attempts: 3, base_delay: 5, timeout: 60

  step :validate do
    fn input, _ctx ->
      %{order_id: input["order_id"], valid: true}
    end
  end

  step :charge_payment, depends_on: [:validate] do
    fn deps, _ctx ->
      %{charged: true, amount: deps["validate"]["amount"]}
    end
  end

  step :send_confirmation, depends_on: [:charge_payment] do
    fn deps, _ctx ->
      %{sent: true}
    end
  end
end
```

See `PgFlow.Flow` moduledocs for the full DSL reference (step options, map macro, handler input, error handling).

### 3. Compile the Flow to Database

Workers compile new definitions at startup and verify existing definitions before polling.
Generated definition migrations remain available for existing deployment workflows:

```bash
mix pgflow.gen.flow_migration MyApp.Flows.ProcessOrder
mix ecto.migrate
```

For a production shape change, drain and stop the affected workers first. Prefer a
new flow slug to preserve old run history. Explicitly replacing an existing
definition through a generated migration or runtime upsert can delete its history;
back up and follow the [upgrade guidance](docs/UPGRADING_UPSTREAM_2026_09.md).

### 4. Configure and Start

```elixir
# config/config.exs
config :my_app, MyApp.PgFlow,
  repo: MyApp.Repo,
  flows: [MyApp.Flows.ProcessOrder, MyApp.Flows.Import],
  jobs: [MyApp.Jobs.SendEmail],
  heartbeat_interval: 10_000,           # refresh persisted worker health (maximum: 20s)
  signal_strategy: :notify,             # use LISTEN/NOTIFY for low-latency (requires pgmq 1.8+)
  worker_options: %{
    MyApp.Flows.Import => [max_concurrency: 4, batch_size: 2]
  }
```

If `:repo` connects through a transaction-mode pooler (such as PgBouncer or Neon's `-pooler` endpoint), `LISTEN` does not work reliably over the pooled connection, and workers fall back to their slow poll. Set `:notify_url` to the direct (unpooled) URL of the same database, and `PgFlow.Signal.Notify` listens there instead:

```elixir
# config/runtime.exs
config :my_app, MyApp.PgFlow, notify_url: System.get_env("DATABASE_DIRECT_URL")
```

The listener inherits the repo's `:ssl`, `:ssl_opts`, `:socket_options` and `:parameters`. If the repo does not use TLS but the direct server needs it, add `?ssl=true` to the URL. Postgrex ignores `sslmode`, so PgFlow raises at boot when the URL sets `sslmode=require` and TLS is off.

Per-worker `max_concurrency` and `batch_size` override the global defaults for specific flows or jobs. Keys must appear in `:flows` or `:jobs`; an entry applies to that module's worker whether `PgFlow.FlowStarter` or `PgFlow.start_worker/2` starts it. `PgFlow.start_worker/2` accepts the same options and takes precedence over `worker_options`; a module started only at runtime (not listed in `:flows` or `:jobs`) takes its overrides from that call.

All options have sensible defaults — only `repo` is required. See `PgFlow.Config` for the full list (concurrency, batch size, poll intervals, recovery, etc.).

Workers refresh their persisted heartbeat independently of polling or notification activity. Hosts can query readiness with `PgFlow.Workers.healthy?(MyApp.Repo, "process_order")`, which returns `{:ok, true | false}` or an error tuple when the database is unavailable.

```elixir
# lib/my_app/application.ex
def start(_type, _args) do
  children = [
    MyApp.Repo,
    {PgFlow, Application.fetch_env!(:my_app, MyApp.PgFlow)}
  ]

  opts = [strategy: :one_for_one, name: MyApp.Supervisor]
  Supervisor.start_link(children, opts)
end
```

### Scaling workers at runtime

`PgFlow.scale_worker/2` and `PgFlow.check_worker/2` adjust a running worker on **this node only** (similar to Oban's `scale_queue/2` / `check_queue/2`):

```elixir
{:ok, _} = PgFlow.start_worker(MyApp.Flows.Import)
{:ok, status} = PgFlow.scale_worker(MyApp.Flows.Import, max_concurrency: 6)
PgFlow.check_worker(MyApp.Flows.Import)
```

Contract:

- **Local only** — affects the worker process on this BEAM node, not remote nodes or TypeScript edge workers.
- **Runtime only** — limits live in memory; a crash or supervisor restart restores values from config / `worker_options` / `start_worker/2`, not the last scaled values.
- **Scale-down** — never interrupts active task handlers; running tasks finish, then new claims respect the lower limit.
- **Scale-up** — triggers an immediate poll so queued work can start without waiting for the next scheduled poll or notify fallback.
- **Timeout** — both accept `timeout:` (default `5_000` ms) for the call to the worker. When it elapses the caller exits; a timed-out scale may already have been applied.

### 5. Trigger a Flow

```elixir
# Async — returns immediately with run_id
{:ok, run_id} = PgFlow.start_flow(MyApp.Flows.ProcessOrder, %{"order_id" => 123})

# Sync — waits for completion (with optional timeout)
{:ok, run} = PgFlow.start_flow_sync(:process_order, %{"order_id" => 123}, timeout: 30_000)

# Check run status
{:ok, run} = PgFlow.get_run(run_id)
{:ok, run} = PgFlow.get_run_with_states(run_id)
```

## Background Jobs

PgFlow supports simple background jobs — one-off tasks like sending emails or processing webhooks. Jobs are single-step flows under the hood, reusing the same queuing infrastructure, retries, and dashboard visibility.

```elixir
defmodule MyApp.Jobs.SendEmail do
  use PgFlow.Job

  @job queue: :send_email, max_attempts: 5, base_delay: 10, timeout: 120

  perform :deliver do
    fn input, _ctx ->
      Mailer.send(input["to"], input["subject"], input["body"])
      %{sent: true}
    end
  end
end
```

The step name in `perform :deliver do` is optional — when omitted, it defaults to the `@job` queue/slug value.

See `PgFlow.Job` moduledocs for the full options reference.

```bash
# Compile to database
mix pgflow.gen.job_migration MyApp.Jobs.SendEmail
mix ecto.migrate
```

```elixir
# Enqueue a job
{:ok, run_id} = PgFlow.enqueue(MyApp.Jobs.SendEmail, %{"to" => "user@example.com", "subject" => "Hello"})
```

## Cron Scheduling

By default, PgFlow uses [pg_cron](https://github.com/citusdata/pg_cron) when it is installed for the current database and the role has access to its schema. Otherwise a supervised Elixir process runs recurring flows and jobs. Declare the schedule on the module:

```elixir
@flow queue: :daily_report, cron: [schedule: "0 9 * * *", input: %{"type" => "daily"}]
```

```elixir
@job queue: :cleanup, cron: [schedule: "@hourly"]
```

Apply **helpers V08** before deploying these workers or running new schedule migrations. On core V03 with helpers V07, run `mix pgflow.setup --upgrade` followed by `mix ecto.migrate`.

Generate and apply a flow or job migration with `mix pgflow.gen.flow_migration` or `mix pgflow.gen.job_migration`. Both use portable SQL by default. Starting a worker never registers or changes schedules. You can also manage a compiled flow or job explicitly:

```elixir
PgFlow.Definitions.schedule(MyApp.Repo, "daily_report", "0 9 * * *", input: %{"type" => "daily"})
PgFlow.Definitions.set_cron_active(MyApp.Repo, "daily_report", false)
PgFlow.Definitions.unschedule(MyApp.Repo, "daily_report")
```

Set `cron_backend` in the PgFlow supervisor options. Use `:auto` (default), force `:elixir` or `:pg_cron`, or use `:disabled` to turn off cron in the application. Existing database jobs keep running independently. Match explicit backend choices in migrations with `--cron-backend elixir` or `--cron-backend pg_cron`. Use the same database role for registration and management. **Switching backends does not move schedules.** This includes `:auto` selecting `pg_cron` after someone installs it: Elixir schedules then stop until you register them again. The scheduler logs a warning naming them, and `mix pgflow.check_schema` reports stopped and duplicated schedules. To move a schedule, call `PgFlow.Definitions.unschedule/2`, which clears both backends, then register it again. A runtime error reading `cron.job` surfaces as an error.

An application role other than the table owner needs `SELECT, INSERT, UPDATE, DELETE` on `pgflow.cron_schedules`. Pausing or resuming a `pg_cron` schedule needs `EXECUTE` on `cron.alter_job`, which `pg_cron` does not grant by default.

Migrations generated before helpers V08 call `cron.schedule` directly and still need `pg_cron` when replayed. Migrations that call `PgFlow.FlowCompiler.compile/1` at run time must come after the V08 wrapper or pass `cron_backend: :pg_cron`.

The Elixir scheduler needs at least one running PgFlow supervisor. It polls at most `cron_poll_interval` milliseconds apart (default `15_000`). On first discovery it sets the next future occurrence. After downtime it fires an overdue schedule once. PostgreSQL row locks keep multiple nodes from starting the same occurrence twice. This protects run creation. Step handlers still need to tolerate retries.

Use five-field cron expressions. Both backends run a schedule when either day field matches, if day-of-month and weekday are both restricted. The Elixir backend does not support `@reboot`, `$` or `pg_cron`'s `N seconds` syntax.

The Elixir backend defaults to `Etc/UTC`. For other zones, configure an Elixir time zone database, then pass `--cron-timezone` when generating a migration or `timezone:` to `PgFlow.Definitions.schedule/4`. The supervisor's `cron_timezone:` is only the default for `schedule/4`. Generated migrations do not use it. When clocks change, schedules with a fixed time still run once that day. The `pg_cron` backend ignores these options and uses the server's `cron.timezone`.

## Mix Tasks

### One-time setup

Run these once when adding pgflow to a project. Migrations are applied via `mix ecto.migrate`.

| Task                                             | Description                                                 |
|--------------------------------------------------|-------------------------------------------------------------|
| `mix pgflow.gen.postgres_extensions_migration`   | Migration: citext, pg_trgm, pgcrypto, optional pg_cron      |
| `mix pgflow.gen.pgmq_migration`                  | Migration: pgmq via SQL-only install                        |
| `mix pgflow.setup`                               | Wrapper migration: core schema + helpers                    |
| `mix pgflow.setup --upgrade`                     | New forward-only wrapper for core/helpers version bumps       |
| `mix pgflow.gen.helpers_migration`               | Migration: Elixir helpers standalone (setup bundles these)  |
| `mix pgflow_dashboard.gen.indexes`               | Migration: optional dashboard and run search indexes        |
| `mix pgflow.stamp`                               | Adopt an existing pgflow schema into EctoEvolver tracking   |

### Per-flow / per-job

Run once per flow or job module. Each generates a migration that compiles the flow/job definition into the database.

| Task                                             | Description                                                 |
|--------------------------------------------------|-------------------------------------------------------------|
| `mix pgflow.gen.flow_migration MyApp.Flow`       | Generate migration to compile flow to database              |
| `mix pgflow.gen.job_migration MyApp.Job`         | Generate migration to compile job to database               |

### Verification & test DB

| Task                                             | Description                                                 |
|--------------------------------------------------|-------------------------------------------------------------|
| `mix pgflow.check_schema`                        | Verify pgflow database schema compatibility                 |
| `mix pgflow.test.setup`                          | Set up test database                                        |
| `mix pgflow.test.reset`                          | Reset test database (teardown + setup)                      |
| `mix pgflow.test.teardown`                       | Tear down test database                                     |

## Dashboard

PgFlow includes an optional Phoenix LiveView dashboard for monitoring workflows, jobs, workers, and cron schedules in real-time.

See [DASHBOARD.md](docs/DASHBOARD.md) for installation instructions.

## LiveView Integration

`PgFlow.LiveClient` provides a LiveView-native client for tracking flow and job runs in real-time. It manages PubSub subscriptions and applies incremental updates to `%Run{}` structs in your socket assigns:

```elixir
defmodule MyAppWeb.OrderLive do
  use MyAppWeb, :live_view
  alias PgFlow.LiveClient

  def mount(_params, _session, socket) do
    {:ok, LiveClient.init(socket, pubsub: MyApp.PubSub)}
  end

  def handle_event("process", params, socket) do
    {:ok, socket} = LiveClient.start_flow(socket, :process_order, params)
    {:noreply, socket}
  end

  def handle_info({:pgflow, _, _} = msg, socket) do
    {:noreply, LiveClient.handle_info(msg, socket)}
  end
end
```

Requires the `:pubsub` option in your PgFlow config. See [LIVE_CLIENT.md](docs/LIVE_CLIENT.md) for the full API, multiple run tracking, and struct reference.

## Demo App

See [`demo/README.md`](https://github.com/agoodway/pgflow/blob/main/demo/README.md) for a Phoenix LiveView application demonstrating PgFlow with real-time flow visualization.

## Telemetry

PgFlow emits `:telemetry` events across worker, poll, task, and run lifecycles for monitoring and metrics collection. See `PgFlow.Telemetry` moduledocs for event names, measurements, and metadata.

## Testing

```bash
# Start the dedicated integration database
docker compose -f test/support/db/compose.yaml up -d

# Run tests
PGFLOW_REQUIRE_DB=1 mix test
# Run separately: migration tests change the shared test schema.
PGFLOW_REQUIRE_DB=1 mix test --only migration
```

Without a database at `localhost:54323` the suite silently excludes every `:integration` test and still reports success. Set `PGFLOW_REQUIRE_DB=1` (recommended in CI) to make an unreachable database fail the run instead.

## Compatibility with PgFlow TypeScript/Deno

Compatibility targets upstream pgflow 0.17.2
(`baa9e43f5f9122133deacbc3e8ffc80e284b4f50`), reported by
`PgFlow.upstream_sha/0` and `PgFlow.compatibility_report/0`. Elixir and
TypeScript 0.17.x workers share one database in flow mode. TypeScript still
coerces falsy handler output (`false`, `0`, `""`) to null; Elixir preserves
those values. See [UPSTREAM_COMPATIBILITY.md](docs/UPSTREAM_COMPATIBILITY.md)
and the [October upgrade guide](docs/UPGRADING_UPSTREAM_2026_10.md).

Worker tuning and notifications are runtime-only and do not touch the shared
schema. `worker_options`, `PgFlow.start_worker/2`, and `PgFlow.scale_worker/2`
play the role of the TypeScript worker's `maxConcurrent` and `batchSize`;
upstream has no runtime scaling. Upstream workers never use LISTEN/NOTIFY.
With `signal_strategy: :notify`, PgFlow recreates pgmq's insert trigger on
each flow queue as `DEFERRABLE INITIALLY DEFERRED` so a long producer
transaction no longer blocks other producers (`notify_trigger: :pgmq_default`
keeps pgmq's trigger). TypeScript workers and producers sharing those queues
are unaffected. See [ELIXIR_VS_SUPABASE.md](docs/ELIXIR_VS_SUPABASE.md#queue-notifications).

## AI agents

The `pgflow` skill in the
[GoodSkills](https://github.com/agoodway/GoodSkills/tree/main/skills/pgflow)
repository teaches an AI agent how to install, configure, operate and debug
PgFlow in Elixir/Phoenix, define flows and jobs, schedule recurring work, and
set up the dashboard and LiveView tracking. Install it in the current project,
or globally with `-g`:

```bash
npx skills add agoodway/GoodSkills --skill pgflow
npx skills add agoodway/GoodSkills --skill pgflow -g
```

## License

MIT
