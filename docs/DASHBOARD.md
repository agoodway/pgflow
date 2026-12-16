# PgFlow Dashboard

A Phoenix LiveView dashboard for monitoring PgFlow workflows, jobs, and cron schedules.

## Installation

### 1. Install PgFlow

The dashboard reads the existing PgFlow schema through PgFlow's typed core APIs. For a new PgFlow installation, generate and run the standard PgFlow migration:

```bash
mix pgflow.setup
mix ecto.migrate
```

No separate dashboard database migration is required. The historical `PgFlowDashboard.Migration` and its `pgflow_dashboard` views and functions remain available for compatibility with external SQL consumers. Existing installations may leave those objects in place; the core-backed LiveView dashboard does not require them to be removed or upgraded.

After an upstream alignment upgrade, run `mix pgflow.check_schema` and deploy a matching Elixir release before enabling the dashboard against the upgraded schema. See [UPGRADING_UPSTREAM_2026_09.md](UPGRADING_UPSTREAM_2026_09.md).

### 2. Add to Supervision Tree

In `lib/my_app/application.ex`:

```elixir
children = [
  MyApp.Repo,
  MyAppWeb.Endpoint,
  PgFlowDashboard
]
```

### 3. Add Routes

In `lib/my_app_web/router.ex`:

```elixir
import PgFlowDashboard.Router

scope "/" do
  pipe_through [:browser]

  pgflow_dashboard "/pgflow",
    repo: MyApp.Repo,
    pubsub: MyApp.PubSub
end
```

### 4. Add LiveFilter Dependency

The dashboard's Runs page uses [LiveFilter](https://github.com/agoodway/livefilter) for filtering and pagination. Since it's an optional dependency of pgflow, you must add it explicitly:

```elixir
# mix.exs
def deps do
  [
    {:pgflow, "~> 0.10.0"},
    {:livefilter, "~> 0.3.0"}
  ]
end
```

Then fetch:

```bash
mix deps.get
```

### 5. Configure Assets

**JavaScript hooks** — Add both PgFlow Dashboard and LiveFilter hooks to your LiveSocket in `assets/js/app.js`:

```javascript
import { CopyToClipboard, DarkMode, GraphNodeKeyboard, KeyboardShortcuts, ShortcutsModal, MobileMenu } from "pgflow/priv/static/pgflow_dashboard/hooks/index.js"
import { hooks as liveFilterHooks } from "livefilter/priv/static/live_filter.js"

let liveSocket = new LiveSocket("/live", Socket, {
  hooks: { ...liveFilterHooks, CopyToClipboard, DarkMode, GraphNodeKeyboard, KeyboardShortcuts, ShortcutsModal, MobileMenu, ...yourOtherHooks }
})
```

**esbuild** — LiveFilter's JS import requires `NODE_PATH` to resolve `deps/`. In `config/config.exs`:

```elixir
config :esbuild,
  version: "0.25.4",
  my_app: [
    args: ~w(js/app.js --bundle --target=es2022 --outdir=../priv/static/assets/js),
    cd: Path.expand("../assets", __DIR__),
    env: %{
      "NODE_PATH" => Path.expand("../deps", __DIR__)
    }
  ]
```

**Tailwind** — Add the dashboard, LiveFilter, and DaisyUI component paths so Tailwind generates their classes. In your CSS file (e.g. `assets/css/app.css`):

```css
@source "../../deps/pgflow/lib/pgflow_dashboard";
@source "../../deps/daisy_ui_components";
@source "../../deps/livefilter";
```

Or if using `tailwind.config.js`:

```javascript
module.exports = {
  content: [
    // ... existing paths ...
    "../deps/pgflow/lib/pgflow_dashboard/**/*.*ex",
    "../deps/daisy_ui_components/**/*.*ex",
    "../deps/livefilter/**/*.*ex",
  ],
}
```

### 6. Visit the Dashboard

Start your server and navigate to `/pgflow`.

## Authentication

**Protect the dashboard in production.** Use `pipe_through` to guard the routes:

```elixir
scope "/" do
  pipe_through [:browser, :require_authenticated_admin]

  pgflow_dashboard "/pgflow",
    repo: MyApp.Repo,
    pubsub: MyApp.PubSub
end
```

Or use the `:on_mount` option for LiveView-level auth:

```elixir
pgflow_dashboard "/pgflow",
  repo: MyApp.Repo,
  pubsub: MyApp.PubSub,
  on_mount: [{MyAppWeb.AdminAuth, :ensure_admin}]
```

## Configuration

| Option               | Type    | Default      | Description                                                          |
| -------------------- | ------- | ------------ | -------------------------------------------------------------------- |
| `repo`               | atom    | *required*   | Ecto repository module                                               |
| `pubsub`             | atom    | *required*   | Phoenix.PubSub module                                                |
| `refresh_interval`   | integer | `5_000`      | Auto-refresh interval in ms                                          |
| `time_zone`          | string  | `"UTC"`      | Time zone for timestamps                                             |
| `default_time_range` | atom    | `:last_24h`  | Default filter (`:last_hour`, `:last_24h`, `:last_7d`, `:last_30d`) |
| `max_grid_runs`      | integer | `50`         | Max runs shown in the activity grid                                  |
| `query_timeout`      | integer | `10_000`     | Database query timeout in ms                                         |
| `enable_pubsub`      | boolean | `true`       | Enable real-time PubSub updates                                      |
| `cache_ttl`          | integer | `5_000`      | Cache TTL for aggregation queries in ms                              |

## Pages

### Overview (`/pgflow`)
Active workers, running count, 24h completions/failures, average duration. Lists recent runs and worker status.

### Flows (`/pgflow/flows`)
All registered flow definitions with 24h statistics (runs, success rate, avg duration).

### Flow Detail (`/pgflow/flows/:slug`)
Flow configuration, run history, and GitHub-style activity grid.

### Jobs (`/pgflow/jobs`)
Background job definitions with 24h statistics. Card view for 12 or fewer jobs, paginated table for more.

### Job Detail (`/pgflow/jobs/:id`)
Job configuration and run history.

### Crons (`/pgflow/crons`)
Scheduled recurring jobs showing cron expression, human-readable schedule, next run time, and active/inactive status.

### Cron Detail (`/pgflow/crons/:id`)
Schedule details and run history for a cron.

### Runs (`/pgflow/runs`)
The runs list shows status, progress, duration, and error previews. Search
matches run IDs and prefixes, flow and step names, step and task errors, and
run input and output. The **Started** filter defaults to Today. Change it to
search older runs. If you set only an end date, search covers the 24 hours
before it.

Payloads are matched as PostgreSQL's JSON text, where quotes, backslashes and
newlines are escaped: search for `say \"hi\"` to find `say "hi"`. Search terms
are part of the page URL, so they reach browser history and access logs. To keep
them out of Phoenix's own logs, add `"search"` to `config :phoenix, :filter_parameters`.

While a search is active, automatic updates pause. Press Enter to refresh
the results or clear the search to resume live updates. If a query times out,
narrow the date range. The dashboard uses `:query_timeout` for both the count
and the page of results (default: 10 seconds per query).

To search inside step and task outputs, use `PgFlow.Runs.list/2` or
`PgFlow.Runs.count/2` with `:payload_contains` and an explicit time window:

```elixir
PgFlow.Runs.list(MyApp.Repo, payload_contains: "receipt-42", time_range: :last_hour)
```

This reads JSON as text, so keep the window small. Without `:time_range` or
`:started_after`, the call returns `{:error, :missing_time_window}`.

### Run Detail (`/pgflow/runs/:id`)
Interactive SVG dependency graph, run-level error banner, step execution timeline, and input/output data inspection.

### Workers (`/pgflow/workers`)
Worker processes with health status (healthy, stale, dead) and active task counts.

### Worker Detail (`/pgflow/workers/:id`)
Worker metadata and task throughput.

## Keyboard Shortcuts

Press `?` to see all shortcuts.

| Shortcut  | Action           |
| --------- | ---------------- |
| `g o`     | Go to Overview   |
| `g w`     | Go to Workers    |
| `g r`     | Go to Runs       |
| `g f`     | Go to Flows      |
| `g j`     | Go to Jobs       |
| `g c`     | Go to Crons      |
| `d`       | Toggle dark mode |
| `?`       | Show shortcuts   |
| `Esc`     | Close modal      |

## Performance Indexes

After installing the core schema, use the same commands to install or upgrade
the optional indexes for the dashboard and `PgFlow.Runs`:

```bash
mix pgflow_dashboard.gen.indexes
mix ecto.migrate
```

`PgFlowDashboard.IndexMigration` uses EctoEvolver to track its own version on
`pgflow.dashboard_indexes_version`. V01 covers the original dashboard indexes that core and helpers don't already
install. V02 adds indexes for active task errors and substring searches on step
errors. Workers don't require these indexes, and the migration doesn't install
the historical dashboard views.

Searches still scan task errors and run input and output, so keep the date range
narrow. Task errors have no trigram index because it would slow down every retry
of a failing task.

Keep earlier generated migrations under the same directory. The generator reads
their contents to pin the target and rollback versions in a new Ecto wrapper, and
prints the rollback version. The original unversioned migration counts as V01, so
upgrading reuses its indexes by name and rolling back V02 keeps them. If you
squashed that migration, change the new wrapper to `down(version: 1)`.

If you roll back the original migration as well, run
`DROP VIEW pgflow.dashboard_indexes_version` before installing the indexes again.
Otherwise V01 still counts as installed and its indexes are skipped.

Run the wrapper separately from `mix pgflow.setup`'s transactional migration.
It builds and drops indexes concurrently with the migration lock disabled, so
run only one migrator at a time. If a build is interrupted, run the migration
again: it replaces the invalid index that PostgreSQL leaves behind. V02 installs `pg_trgm` if needed. If your
migration role cannot install extensions, have a database administrator install
`pg_trgm` first in a schema on the migration role's search path. Rolling back
leaves the extension installed.

## Troubleshooting

**No data showing** -- Verify the core PgFlow migrations ran and that `PgFlow.Metrics.overview(MyApp.Repo)` succeeds in an IEx session.

**Real-time updates not working** -- Check that PubSub is configured and the `PgFlowDashboard` supervisor is running.

**Hooks not working** -- Verify the dashboard hooks (`CopyToClipboard`, `DarkMode`, `GraphNodeKeyboard`, `KeyboardShortcuts`, `ShortcutsModal`, `MobileMenu`) and `liveFilterHooks` are registered with your LiveSocket.

**Runs page filters not rendering** -- Ensure `livefilter` is in your deps, esbuild `NODE_PATH` includes `deps/`, and Tailwind scans `pgflow`, `daisy_ui_components`, and `livefilter` paths.
